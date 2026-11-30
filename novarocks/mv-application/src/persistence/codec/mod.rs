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

//! Canonical conversion between runtime values and private generated
//! persistence DTOs. No function in this module performs I/O.

mod aggregate_state;
mod binding_codec;
pub(crate) mod binding_model;
pub mod keyed;
pub(crate) mod mapping_codec;
mod markers;
mod recovery_record;
mod retirement_record;

pub(crate) use aggregate_state::preflight_aggregate_state_layout;
pub use aggregate_state::{
    decode_aggregate_state_layout, decode_aggregate_state_payload, encode_aggregate_state_layout,
    encode_aggregate_state_payload,
};
pub use binding_model::*;
pub use mapping_codec::*;
pub use markers::*;
pub use recovery_record::*;
pub use retirement_record::*;
mod model;
mod wire;

#[cfg(test)]
mod tests;

pub use model::*;

use bytes::Bytes;
use novarocks_spi::connector::ProviderSourceType;
use prost::Message;

use crate::persistence::generated as proto;
use crate::persistence::identity::{
    AggregateIdentity, ApplyKeyIdentity, BranchIdentity, DocumentRevision, FieldIdentity,
    IdentityError, ObjectIdentity, OutputIdentity, PartitionSpecVersion, SchemaVersion,
    StateSlotIdentity,
};
use crate::persistence::validation::{
    ValidationError, validate_configuration, validate_definition, validate_interpretation,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EncodedDocument {
    bytes: Vec<u8>,
    revision: DocumentRevision,
}

impl EncodedDocument {
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }

    pub fn revision(&self) -> DocumentRevision {
        self.revision
    }
}

#[derive(Debug)]
pub enum PersistenceCodecError {
    MalformedWire(String),
    UnknownFormatVersion {
        document: &'static str,
        version: u32,
    },
    MissingField(&'static str),
    UnknownEnum {
        field: &'static str,
        value: i32,
    },
    InvalidIdentity(IdentityError),
    InvalidDocument(ValidationError),
    ProtobufDecode(prost::DecodeError),
}

/// These reasons belong to the persistence codec, not a repository or compiler.
pub mod failure_reason {
    use std::num::NonZeroU16;
    pub const MALFORMED_WIRE: NonZeroU16 = NonZeroU16::new(931).unwrap();
    pub const UNKNOWN_FORMAT: NonZeroU16 = NonZeroU16::new(932).unwrap();
    pub const MISSING_FIELD: NonZeroU16 = NonZeroU16::new(933).unwrap();
    pub const UNKNOWN_ENUM: NonZeroU16 = NonZeroU16::new(934).unwrap();
    pub const INVALID_IDENTITY: NonZeroU16 = NonZeroU16::new(935).unwrap();
    pub const INVALID_DOCUMENT: NonZeroU16 = NonZeroU16::new(936).unwrap();
    pub const PROTOBUF_DECODE: NonZeroU16 = NonZeroU16::new(937).unwrap();
}
impl novarocks_failure_contract::FailureProjection for PersistenceCodecError {
    fn failure_fact(&self) -> novarocks_failure_contract::FailureFact {
        use novarocks_failure_contract::{FailureClass as C, FailureFact, FailureReason, domain};
        let (class, reason) = match self {
            Self::MalformedWire(_) => (C::Data, failure_reason::MALFORMED_WIRE),
            Self::UnknownFormatVersion { .. } => (C::Unsupported, failure_reason::UNKNOWN_FORMAT),
            Self::MissingField(_) => (C::Data, failure_reason::MISSING_FIELD),
            Self::UnknownEnum { .. } => (C::Data, failure_reason::UNKNOWN_ENUM),
            Self::InvalidIdentity(_) => (C::Data, failure_reason::INVALID_IDENTITY),
            Self::InvalidDocument(_) => (C::Data, failure_reason::INVALID_DOCUMENT),
            Self::ProtobufDecode(_) => (C::Data, failure_reason::PROTOBUF_DECODE),
        };
        FailureFact::new(class, FailureReason::new(domain::METADATA, reason))
    }
}

impl std::fmt::Display for PersistenceCodecError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MalformedWire(message) => write!(formatter, "malformed MV protobuf: {message}"),
            Self::UnknownFormatVersion { document, version } => write!(
                formatter,
                "unsupported MV {document} format version {version}"
            ),
            Self::MissingField(field) => {
                write!(
                    formatter,
                    "MV persistence document is missing required field {field}"
                )
            }
            Self::UnknownEnum { field, value } => {
                write!(
                    formatter,
                    "MV persistence field {field} has unknown enum value {value}"
                )
            }
            Self::InvalidIdentity(error) => write!(formatter, "invalid MV identity: {error}"),
            Self::InvalidDocument(error) => write!(formatter, "invalid MV document: {error}"),
            Self::ProtobufDecode(error) => {
                write!(formatter, "failed to decode MV protobuf: {error}")
            }
        }
    }
}

impl std::error::Error for PersistenceCodecError {}

impl From<ValidationError> for PersistenceCodecError {
    fn from(value: ValidationError) -> Self {
        Self::InvalidDocument(value)
    }
}

impl From<IdentityError> for PersistenceCodecError {
    fn from(value: IdentityError) -> Self {
        Self::InvalidIdentity(value)
    }
}

pub fn build_definition(
    created_at_ms: u64,
    query: QuerySource,
) -> Result<DefinitionDocument, PersistenceCodecError> {
    let document = DefinitionDocument {
        created_at_ms,
        query,
    };
    validate_definition(&document)?;
    Ok(document)
}

pub fn encode_definition(
    document: &DefinitionDocument,
) -> Result<EncodedDocument, PersistenceCodecError> {
    validate_definition(document)?;
    encode_message(definition_to_proto(document))
}

pub fn decode_definition(bytes: &[u8]) -> Result<DefinitionDocument, PersistenceCodecError> {
    wire::preflight(bytes, wire::Schema::DefinitionDocument)?;
    let dto =
        proto::DefinitionDocument::decode(bytes).map_err(PersistenceCodecError::ProtobufDecode)?;
    let version = required(dto.format_version, "definition.format_version")?;
    if version != DEFINITION_FORMAT_VERSION {
        return Err(PersistenceCodecError::UnknownFormatVersion {
            document: "definition",
            version,
        });
    }
    let document = definition_from_proto(dto)?;
    validate_definition(&document)?;
    ensure_canonical(bytes, definition_to_proto(&document))?;
    Ok(document)
}

pub use keyed::{
    decode_keyed_interpretation as decode_interpretation,
    encode_keyed_interpretation as encode_interpretation,
};

#[derive(Clone, PartialEq, Message)]
struct RetiredDropDefinition {
    #[prost(uint32, optional, tag = "1")]
    format_version: Option<u32>,
    #[prost(message, optional, tag = "2")]
    query: Option<proto::QuerySource>,
    #[prost(bytes, repeated, tag = "3")]
    occurrences: Vec<Vec<u8>>,
    #[prost(bytes, repeated, tag = "4")]
    outputs: Vec<Vec<u8>>,
    #[prost(bytes, optional, tag = "5")]
    computation_identity: Option<Vec<u8>>,
    #[prost(uint64, optional, tag = "6")]
    created_at_ms: Option<u64>,
}

#[derive(Clone, PartialEq, Message)]
struct RetiredDropInterpretation {
    #[prost(uint32, optional, tag = "1")]
    format_version: Option<u32>,
    #[prost(bytes, optional, tag = "2")]
    definition_revision: Option<Vec<u8>>,
    #[prost(bytes, optional, tag = "3")]
    computation_identity: Option<Vec<u8>>,
    #[prost(message, repeated, tag = "4")]
    outputs: Vec<proto::OutputBinding>,
    #[prost(bytes, repeated, tag = "5")]
    state_slots: Vec<Vec<u8>>,
    #[prost(bytes, repeated, tag = "7")]
    aggregates: Vec<Vec<u8>>,
    #[prost(message, optional, tag = "9")]
    target: Option<proto::TargetBinding>,
}

#[derive(Clone, PartialEq, Message)]
struct RetiredDropBinding {
    #[prost(uint32, optional, tag = "1")]
    format_version: Option<u32>,
    #[prost(message, repeated, tag = "2")]
    data_versions: Vec<proto::DataVersionFormat>,
}

/// A retired D1/L2/B1 graph can identify an ordinary MV for deletion. It
/// supplies neither a readable publication nor a reusable interpretation.
pub(crate) fn prove_retired_nonaggregate_drop(
    d: &[u8],
    l: &[u8],
    b: &[u8],
    definition_revision: DocumentRevision,
    object_id: &novarocks_spi::connector::ConnectorTableObjectId,
) -> Result<(), crate::persistence::documents::MvDocumentError> {
    use crate::persistence::documents::MvDocumentError;
    use novarocks_spi::connector::{ConnectorError, ConnectorErrorKind};

    wire::preflight(d, wire::Schema::RetiredDropDefinition)?;
    wire::preflight(l, wire::Schema::RetiredDropInterpretation)?;
    wire::preflight(b, wire::Schema::RetiredDropBinding)?;
    let d = RetiredDropDefinition::decode(d).map_err(PersistenceCodecError::ProtobufDecode)?;
    let l = RetiredDropInterpretation::decode(l).map_err(PersistenceCodecError::ProtobufDecode)?;
    let b = RetiredDropBinding::decode(b).map_err(PersistenceCodecError::ProtobufDecode)?;
    if !l.aggregates.is_empty() || !l.state_slots.is_empty() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "MV DROP cannot manage an aggregate materialized view",
        )
        .into());
    }
    let target = required(l.target, "retired interpretation.target")?;
    if d.format_version != Some(1)
        || l.format_version != Some(2)
        || b.format_version != Some(1)
        || d.computation_identity.as_ref().is_none_or(Vec::is_empty)
        || d.computation_identity != l.computation_identity
        || l.definition_revision.as_deref() != Some(definition_revision.as_bytes())
        || target.object_id.as_deref() != Some(object_id.as_bytes().as_ref())
        || target.schema_version.as_ref().is_none_or(Vec::is_empty)
        || target
            .partition_spec_version
            .as_ref()
            .is_none_or(Vec::is_empty)
        || d.outputs.is_empty()
        || d.outputs.len() != l.outputs.len()
        || d.occurrences.len() != b.data_versions.len()
        || l.outputs.iter().any(|output| {
            output.output_id.as_ref().is_none_or(Vec::is_empty)
                || output.target_field_id.as_ref().is_none_or(Vec::is_empty)
                || output.source_type.as_ref().is_none_or(Vec::is_empty)
                || output.nullable.is_none()
        })
    {
        return Err(MvDocumentError::Contract(
            "Retired MV definition and interpretation cannot establish exact non-aggregate identity".into(),
        ));
    }
    let definition = definition_from_proto(proto::DefinitionDocument {
        format_version: d.format_version,
        query: d.query,
        created_at_ms: d.created_at_ms,
    })?;
    validate_definition(&definition)?;
    Ok(())
}

pub const CONFIGURATION_FORMAT_VERSION: u32 = 2;

pub fn encode_configuration(
    document: &ConfigurationDocument,
) -> Result<EncodedDocument, PersistenceCodecError> {
    validate_configuration(document)?;
    encode_message(configuration_to_proto(document))
}

pub fn decode_configuration(bytes: &[u8]) -> Result<ConfigurationDocument, PersistenceCodecError> {
    wire::preflight(bytes, wire::Schema::ConfigurationDocument)?;
    let dto = proto::ConfigurationDocument::decode(bytes)
        .map_err(PersistenceCodecError::ProtobufDecode)?;
    let version = required(dto.format_version, "configuration.format_version")?;
    if version != CONFIGURATION_FORMAT_VERSION {
        return Err(PersistenceCodecError::UnknownFormatVersion {
            document: "configuration",
            version,
        });
    }
    let document = ConfigurationDocument {
        max_staleness_ms: dto.max_staleness_ms,
    };
    validate_configuration(&document)?;
    ensure_canonical(bytes, configuration_to_proto(&document))?;
    Ok(document)
}

fn encode_message(message: impl Message) -> Result<EncodedDocument, PersistenceCodecError> {
    let encoded_len = message.encoded_len();
    let mut bytes = Vec::with_capacity(encoded_len);
    message
        .encode(&mut bytes)
        .expect("encoding a protobuf into a sufficiently sized Vec cannot fail");
    Ok(EncodedDocument {
        revision: DocumentRevision::from_canonical_bytes(&bytes),
        bytes,
    })
}

fn ensure_canonical(source: &[u8], message: impl Message) -> Result<(), PersistenceCodecError> {
    if message.encode_to_vec() != source {
        return Err(PersistenceCodecError::MalformedWire(
            "document does not use canonical field and set ordering".to_string(),
        ));
    }
    Ok(())
}

fn required<T>(value: Option<T>, field: &'static str) -> Result<T, PersistenceCodecError> {
    value.ok_or(PersistenceCodecError::MissingField(field))
}

fn enum_value<T>(
    value: Option<i32>,
    field: &'static str,
    convert: impl FnOnce(i32) -> Option<T>,
) -> Result<T, PersistenceCodecError> {
    let value = required(value, field)?;
    convert(value).ok_or(PersistenceCodecError::UnknownEnum { field, value })
}

fn canonicalize_interpretation(document: &mut InterpretationDocument) {
    document
        .outputs
        .sort_by(|left, right| left.output_id.cmp(&right.output_id));
    document
        .state_slots
        .sort_by(|left, right| left.slot_id.cmp(&right.slot_id));
    document
        .aggregates
        .sort_by(|left, right| left.aggregate_id.cmp(&right.aggregate_id));
    for aggregate in &mut document.aggregates {
        aggregate.source_fields.sort();
    }
    document
        .target
        .fields
        .sort_by(|left, right| left.logical_identity.cmp(&right.logical_identity));
}

fn definition_to_proto(document: &DefinitionDocument) -> proto::DefinitionDocument {
    proto::DefinitionDocument {
        created_at_ms: Some(document.created_at_ms),
        format_version: Some(DEFINITION_FORMAT_VERSION),
        query: Some(proto::QuerySource {
            effective_sql: Some(document.query.effective_sql.clone()),
            dialect: Some(match document.query.dialect {
                QueryDialect::Trino => proto::QueryDialect::Trino as i32,
            }),
            resolution: Some(proto::ResolutionContext {
                default_catalog: Some(document.query.resolution.default_catalog.clone()),
                default_namespace: Some(document.query.resolution.default_namespace.clone()),
            }),
        }),
    }
}

fn definition_from_proto(
    dto: proto::DefinitionDocument,
) -> Result<DefinitionDocument, PersistenceCodecError> {
    let query = required(dto.query, "definition.query")?;
    let resolution = required(query.resolution, "definition.query.resolution")?;
    Ok(DefinitionDocument {
        created_at_ms: required(dto.created_at_ms, "definition.created_at_ms")?,
        query: QuerySource {
            effective_sql: required(query.effective_sql, "definition.query.effective_sql")?,
            dialect: enum_value(query.dialect, "definition.query.dialect", |value| {
                (value == proto::QueryDialect::Trino as i32).then_some(QueryDialect::Trino)
            })?,
            resolution: ResolutionContext {
                default_catalog: required(
                    resolution.default_catalog,
                    "definition.query.resolution.default_catalog",
                )?,
                default_namespace: required(
                    resolution.default_namespace,
                    "definition.query.resolution.default_namespace",
                )?,
            },
        },
    })
}

fn decode_source_type(
    value: Option<Vec<u8>>,
    field: &'static str,
) -> Result<ProviderSourceType, PersistenceCodecError> {
    ProviderSourceType::from_canonical_bytes(&required(value, field)?)
        .map_err(|cause| PersistenceCodecError::MalformedWire(cause.to_string()))
}

fn interpretation_to_proto(document: &InterpretationDocument) -> proto::InterpretationDocument {
    proto::InterpretationDocument {
        format_version: Some(keyed::KEYED_INTERPRETATION_FORMAT_VERSION),
        definition_revision: Some(document.definition_revision.as_bytes().to_vec()),
        outputs: document
            .outputs
            .iter()
            .map(|value| proto::OutputBinding {
                output_id: Some(value.output_id.as_bytes().to_vec()),
                target_field_id: Some(value.target_field_id.as_bytes().to_vec()),
                source_type: Some(value.source_type.canonical_bytes()),
                nullable: Some(value.nullable),
            })
            .collect(),
        state_slots: document
            .state_slots
            .iter()
            .map(|value| proto::StateSlot {
                slot_id: Some(value.slot_id.as_bytes().to_vec()),
                target_field_id: Some(value.target_field_id.as_bytes().to_vec()),
                source_type: Some(value.source_type.canonical_bytes()),
                nullable: Some(value.nullable),
                role: Some(match value.role {
                    StateRole::Single => 1,
                    StateRole::AvgSum => 2,
                    StateRole::AvgCount => 3,
                    StateRole::RetractionCount => 4,
                }),
                encoding: Some(match value.encoding {
                    StateEncoding::NativeColumnV1 => 1,
                }),
            })
            .collect(),
        apply_key: document.apply_key.as_ref().map(|key| proto::ApplyKey {
            kind: Some(match key.kind {
                ApplyKeyKind::BaseRowId => 1,
                ApplyKeyKind::JoinRowKey => 2,
                ApplyKeyKind::GroupRowId => 3,
            }),
            components: key
                .components
                .iter()
                .map(|component| proto::ApplyKeyComponent {
                    logical_id: Some(component.logical_id.as_bytes().to_vec()),
                    target_field_id: Some(component.target_field_id.as_bytes().to_vec()),
                })
                .collect(),
        }),
        aggregates: document
            .aggregates
            .iter()
            .map(|value| proto::AggregateInterpretation {
                aggregate_id: Some(value.aggregate_id.as_bytes().to_vec()),
                function_identity: Some(value.function_identity.clone()),
                binding_signature: value.binding_signature.as_ref().map(|bytes| bytes.to_vec()),
                semantic_contract: value
                    .semantic_contract
                    .as_ref()
                    .map(encode_persistent_aggregate),
                source_fields: value
                    .source_fields
                    .iter()
                    .map(|reference| proto::SourceFieldReference {
                        occurrence_id: Some(reference.occurrence_id),
                        field_id: Some(reference.field_id.as_bytes().to_vec()),
                    })
                    .collect(),
                state_slot_ids: value
                    .state_slot_ids
                    .iter()
                    .map(|id| id.as_bytes().to_vec())
                    .collect(),
                branch_id: value.branch_id.as_ref().map(|id| id.as_bytes().to_vec()),
            })
            .collect(),
        branches: document
            .branches
            .iter()
            .map(|value| proto::BranchInterpretation {
                branch_id: Some(value.branch_id.as_bytes().to_vec()),
                relation_occurrence_ids: value.relation_occurrence_ids.clone(),
                output_ids: value
                    .output_ids
                    .iter()
                    .map(|id| id.as_bytes().to_vec())
                    .collect(),
            })
            .collect(),
        target: Some(proto::TargetBinding {
            object_id: Some(document.target.object_id.as_bytes().to_vec()),
            schema_version: Some(document.target.schema_version.as_bytes().to_vec()),
            partition_spec_version: Some(
                document.target.partition_spec_version.as_bytes().to_vec(),
            ),
            fields: document
                .target
                .fields
                .iter()
                .map(|value| proto::PhysicalFieldBinding {
                    kind: Some(match &value.logical_identity {
                        PhysicalFieldLogicalIdentity::Output(_) => 1,
                        PhysicalFieldLogicalIdentity::State(_) => 2,
                        PhysicalFieldLogicalIdentity::ApplyKey(_) => 3,
                        PhysicalFieldLogicalIdentity::Branch(_) => 4,
                    }),
                    logical_id: Some(value.logical_identity.as_bytes().to_vec()),
                    target_field_id: Some(value.target_field_id.as_bytes().to_vec()),
                    source_type: Some(value.source_type.canonical_bytes()),
                    nullable: Some(value.nullable),
                })
                .collect(),
            partition_fields: document
                .target
                .partition_fields
                .iter()
                .map(|field| {
                    let (transform, transform_argument) = match field.transform {
                        TargetPartitionTransform::Identity => (1, None),
                        TargetPartitionTransform::Year => (2, None),
                        TargetPartitionTransform::Month => (3, None),
                        TargetPartitionTransform::Day => (4, None),
                        TargetPartitionTransform::Hour => (5, None),
                        TargetPartitionTransform::Bucket { num_buckets } => (6, Some(num_buckets)),
                        TargetPartitionTransform::Truncate { width } => (7, Some(width)),
                        TargetPartitionTransform::Void => (8, None),
                    };
                    proto::TargetPartitionFieldBinding {
                        partition_field_id: Some(field.partition_field_id.as_bytes().to_vec()),
                        source_target_field_id: Some(
                            field.source_target_field_id.as_bytes().to_vec(),
                        ),
                        transform: Some(transform),
                        transform_argument,
                    }
                })
                .collect(),
        }),
    }
}

fn interpretation_from_proto(
    dto: proto::InterpretationDocument,
) -> Result<InterpretationDocument, PersistenceCodecError> {
    let target = required(dto.target, "interpretation.target")?;
    Ok(InterpretationDocument {
        definition_revision: DocumentRevision::try_from_bytes(&required(
            dto.definition_revision,
            "interpretation.definition_revision",
        )?)?,
        outputs: dto
            .outputs
            .into_iter()
            .map(|value| {
                Ok(OutputBinding {
                    output_id: OutputIdentity::try_new(required(
                        value.output_id,
                        "interpretation.output.output_id",
                    )?)?,
                    target_field_id: FieldIdentity::try_new(required(
                        value.target_field_id,
                        "interpretation.output.target_field_id",
                    )?)?,
                    source_type: decode_source_type(
                        value.source_type,
                        "interpretation.output.source_type",
                    )?,
                    nullable: required(value.nullable, "interpretation.output.nullable")?,
                })
            })
            .collect::<Result<_, PersistenceCodecError>>()?,
        state_slots: dto
            .state_slots
            .into_iter()
            .map(|value| {
                Ok(StateSlot {
                    slot_id: StateSlotIdentity::try_new(required(
                        value.slot_id,
                        "interpretation.state_slot.slot_id",
                    )?)?,
                    target_field_id: FieldIdentity::try_new(required(
                        value.target_field_id,
                        "interpretation.state_slot.target_field_id",
                    )?)?,
                    source_type: decode_source_type(
                        value.source_type,
                        "interpretation.state_slot.source_type",
                    )?,
                    nullable: required(value.nullable, "interpretation.state_slot.nullable")?,
                    role: enum_value(value.role, "interpretation.state_slot.role", |value| {
                        Some(match value {
                            1 => StateRole::Single,
                            2 => StateRole::AvgSum,
                            3 => StateRole::AvgCount,
                            4 => StateRole::RetractionCount,
                            _ => return None,
                        })
                    })?,
                    encoding: enum_value(
                        value.encoding,
                        "interpretation.state_slot.encoding",
                        |value| (value == 1).then_some(StateEncoding::NativeColumnV1),
                    )?,
                })
            })
            .collect::<Result<_, PersistenceCodecError>>()?,
        apply_key: dto
            .apply_key
            .map(|apply_key| {
                Ok::<_, PersistenceCodecError>(ApplyKey {
                    kind: enum_value(apply_key.kind, "interpretation.apply_key.kind", |value| {
                        Some(match value {
                            1 => ApplyKeyKind::BaseRowId,
                            2 => ApplyKeyKind::JoinRowKey,
                            3 => ApplyKeyKind::GroupRowId,
                            _ => return None,
                        })
                    })?,
                    components: apply_key
                        .components
                        .into_iter()
                        .map(|component| {
                            Ok(ApplyKeyComponent {
                                logical_id: ApplyKeyIdentity::try_new(required(
                                    component.logical_id,
                                    "interpretation.apply_key.component.logical_id",
                                )?)?,
                                target_field_id: FieldIdentity::try_new(required(
                                    component.target_field_id,
                                    "interpretation.apply_key.component.target_field_id",
                                )?)?,
                            })
                        })
                        .collect::<Result<_, PersistenceCodecError>>()?,
                })
            })
            .transpose()?,
        aggregates: dto
            .aggregates
            .into_iter()
            .map(|value| {
                Ok(AggregateInterpretation {
                    aggregate_id: AggregateIdentity::try_new(required(
                        value.aggregate_id,
                        "interpretation.aggregate.aggregate_id",
                    )?)?,
                    function_identity: required(
                        value.function_identity,
                        "interpretation.aggregate.function_identity",
                    )?,
                    binding_signature: value.binding_signature.map(Bytes::from),
                    semantic_contract: value
                        .semantic_contract
                        .map(decode_persistent_aggregate)
                        .transpose()?,
                    source_fields: value
                        .source_fields
                        .into_iter()
                        .map(|reference| {
                            Ok(SourceFieldReference {
                                occurrence_id: required(
                                    reference.occurrence_id,
                                    "interpretation.aggregate.source_field.occurrence_id",
                                )?,
                                field_id: FieldIdentity::try_new(required(
                                    reference.field_id,
                                    "interpretation.aggregate.source_field.field_id",
                                )?)?,
                            })
                        })
                        .collect::<Result<_, PersistenceCodecError>>()?,
                    state_slot_ids: value
                        .state_slot_ids
                        .into_iter()
                        .map(StateSlotIdentity::try_new)
                        .collect::<Result<_, _>>()?,
                    branch_id: value.branch_id.map(BranchIdentity::try_new).transpose()?,
                })
            })
            .collect::<Result<_, PersistenceCodecError>>()?,
        branches: dto
            .branches
            .into_iter()
            .map(|value| {
                Ok(BranchInterpretation {
                    branch_id: BranchIdentity::try_new(required(
                        value.branch_id,
                        "interpretation.branch.branch_id",
                    )?)?,
                    relation_occurrence_ids: value.relation_occurrence_ids,
                    output_ids: value
                        .output_ids
                        .into_iter()
                        .map(OutputIdentity::try_new)
                        .collect::<Result<_, _>>()?,
                })
            })
            .collect::<Result<_, PersistenceCodecError>>()?,
        target: TargetBinding {
            object_id: ObjectIdentity::try_new(required(
                target.object_id,
                "interpretation.target.object_id",
            )?)?,
            schema_version: SchemaVersion::try_new(required(
                target.schema_version,
                "interpretation.target.schema_version",
            )?)?,
            partition_spec_version: PartitionSpecVersion::try_new(required(
                target.partition_spec_version,
                "interpretation.target.partition_spec_version",
            )?)?,
            fields: target
                .fields
                .into_iter()
                .map(|value| {
                    let kind =
                        enum_value(value.kind, "interpretation.target.field.kind", |value| {
                            match value {
                                1..=4 => Some(value),
                                _ => None,
                            }
                        })?;
                    let logical_id =
                        required(value.logical_id, "interpretation.target.field.logical_id")?;
                    Ok(PhysicalFieldBinding {
                        logical_identity: match kind {
                            1 => PhysicalFieldLogicalIdentity::Output(OutputIdentity::try_new(
                                logical_id,
                            )?),
                            2 => PhysicalFieldLogicalIdentity::State(StateSlotIdentity::try_new(
                                logical_id,
                            )?),
                            3 => PhysicalFieldLogicalIdentity::ApplyKey(ApplyKeyIdentity::try_new(
                                logical_id,
                            )?),
                            4 => PhysicalFieldLogicalIdentity::Branch(BranchIdentity::try_new(
                                logical_id,
                            )?),
                            _ => unreachable!("physical field kind was validated"),
                        },
                        target_field_id: FieldIdentity::try_new(required(
                            value.target_field_id,
                            "interpretation.target.field.target_field_id",
                        )?)?,
                        source_type: decode_source_type(
                            value.source_type,
                            "interpretation.target.field.source_type",
                        )?,
                        nullable: required(value.nullable, "interpretation.target.field.nullable")?,
                    })
                })
                .collect::<Result<_, PersistenceCodecError>>()?,
            partition_fields: target
                .partition_fields
                .into_iter()
                .map(|value| {
                    let transform = enum_value(
                        value.transform,
                        "interpretation.target.partition_field.transform",
                        |value| match value {
                            1..=8 => Some(value),
                            _ => None,
                        },
                    )?;
                    let transform = match (transform, value.transform_argument) {
                        (1, None) => TargetPartitionTransform::Identity,
                        (2, None) => TargetPartitionTransform::Year,
                        (3, None) => TargetPartitionTransform::Month,
                        (4, None) => TargetPartitionTransform::Day,
                        (5, None) => TargetPartitionTransform::Hour,
                        (6, Some(num_buckets)) => TargetPartitionTransform::Bucket { num_buckets },
                        (7, Some(width)) => TargetPartitionTransform::Truncate { width },
                        (8, None) => TargetPartitionTransform::Void,
                        _ => {
                            return Err(PersistenceCodecError::MalformedWire(
                                "MV target partition transform argument is invalid".into(),
                            ));
                        }
                    };
                    Ok(TargetPartitionFieldBinding {
                        partition_field_id: FieldIdentity::try_new(required(
                            value.partition_field_id,
                            "interpretation.target.partition_field.partition_field_id",
                        )?)?,
                        source_target_field_id: FieldIdentity::try_new(required(
                            value.source_target_field_id,
                            "interpretation.target.partition_field.source_target_field_id",
                        )?)?,
                        transform,
                    })
                })
                .collect::<Result<_, PersistenceCodecError>>()?,
        },
    })
}

fn configuration_to_proto(document: &ConfigurationDocument) -> proto::ConfigurationDocument {
    proto::ConfigurationDocument {
        format_version: Some(CONFIGURATION_FORMAT_VERSION),
        max_staleness_ms: document.max_staleness_ms,
    }
}

fn encode_persistent_aggregate(
    contract: &novarocks_functions::PersistentAggregateContract,
) -> proto::PersistentAggregateContract {
    proto::PersistentAggregateContract {
        function_identity: Some(contract.function.as_str().to_owned()),
        overload_identity: Some(contract.overload.as_str().to_owned()),
        state_format: Some(contract.state_format.as_str().to_owned()),
    }
}

fn decode_persistent_aggregate(
    value: proto::PersistentAggregateContract,
) -> Result<novarocks_functions::PersistentAggregateContract, PersistenceCodecError> {
    use novarocks_functions::PersistentAggregateContract;
    use novarocks_functions::{AggregateStateFormatIdentity, FunctionId, FunctionOverloadId};
    let function = FunctionId::try_new(required(
        value.function_identity,
        "aggregate.semantic_contract.function",
    )?)
    .map_err(|error| PersistenceCodecError::MalformedWire(error.to_string()))?;
    let overload = FunctionOverloadId::try_new(required(
        value.overload_identity,
        "aggregate.semantic_contract.overload",
    )?)
    .map_err(|error| PersistenceCodecError::MalformedWire(error.to_string()))?;
    let state_format = AggregateStateFormatIdentity::try_new(required(
        value.state_format,
        "aggregate.semantic_contract.state_format",
    )?)
    .map_err(|error| PersistenceCodecError::MalformedWire(error.to_string()))?;
    Ok(PersistentAggregateContract {
        function,
        overload,
        state_format,
    })
}
