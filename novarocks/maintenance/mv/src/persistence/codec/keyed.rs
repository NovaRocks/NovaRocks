// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! MV binding and compact publication codecs. Payloads never carry connector I/O.

mod policy;
pub use policy::{PolicyFreshness, PolicySource};

use super::*;
use crate::persistence::documents::MvDocumentError;
use crate::persistence::exact_revision::decode_fact;
use crate::persistence::identity::PublicationIdentity;
use crate::persistence::publication_facts::MvPublicationInputs;
use novarocks_connector_api::connector::ConnectorMvRefreshState;
use novarocks_connector_types::{ConnectorName, ConnectorSemanticFact};

pub const VIEW_INTERPRETATION_FORMAT_VERSION: u32 = 5;
pub use super::binding_codec::{VIEW_BINDING_FORMAT_VERSION, decode_binding, encode_binding};
pub use super::binding_model::BindingDocument;
pub const MAX_DATA_VERSION_BYTES: u16 = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataVersionFormat {
    pub connector: String,
    pub name: String,
    pub version: u16,
    pub max_value_bytes: u16,
}
impl DataVersionFormat {
    /// The bound must come from the connector's format declaration, never the
    /// observed value length or a guessed global maximum.
    pub fn from_fact(
        fact: &ConnectorSemanticFact,
        declared_max: u16,
    ) -> Result<Self, PersistenceCodecError> {
        if fact.declared_max_value_bytes() != Some(declared_max) {
            return malformed("data-version maximum differs from the connector format declaration");
        }
        let value = Self {
            connector: fact.connector().as_str().into(),
            name: fact.format().into(),
            version: fact.version(),
            max_value_bytes: declared_max,
        };
        value.validate()?;
        if fact.value().len() > usize::from(declared_max) {
            return malformed("data-version value exceeds its declared format maximum");
        }
        Ok(value)
    }
    pub fn from_issued_fact(fact: &ConnectorSemanticFact) -> Result<Self, PersistenceCodecError> {
        let maximum = fact.declared_max_value_bytes().ok_or_else(|| {
            PersistenceCodecError::MalformedWire(
                "connector data-version format has no declared maximum".into(),
            )
        })?;
        Self::from_fact(fact, maximum)
    }
    pub(super) fn to_proto(&self) -> proto::DataVersionFormat {
        proto::DataVersionFormat {
            provider: Some(self.connector.clone()),
            name: Some(self.name.clone()),
            version: Some(u32::from(self.version)),
            max_value_bytes: Some(u32::from(self.max_value_bytes)),
        }
    }

    pub(super) fn from_proto(
        value: proto::DataVersionFormat,
    ) -> Result<Self, PersistenceCodecError> {
        let to_u16 = |wire, field| {
            u16::try_from(required(wire, field)?)
                .map_err(|_| PersistenceCodecError::MalformedWire(format!("{field} exceeds u16")))
        };
        let format = Self {
            connector: required(value.provider, "binding.data_version.provider")?,
            name: required(value.name, "binding.data_version.name")?,
            version: to_u16(value.version, "binding.data_version.version")?,
            max_value_bytes: to_u16(
                value.max_value_bytes,
                "binding.data_version.max_value_bytes",
            )?,
        };
        format.validate()?;
        Ok(format)
    }

    pub(super) fn validate(&self) -> Result<(), PersistenceCodecError> {
        if self.max_value_bytes == 0 || self.max_value_bytes > MAX_DATA_VERSION_BYTES {
            return malformed("binding data-version maximum must be between 1 and 256");
        }
        let connector = ConnectorName::parse(&self.connector)
            .map_err(|e| PersistenceCodecError::MalformedWire(e.to_string()))?;
        if self.name.is_empty()
            || self.name.len() > 128
            || !self.name.is_ascii()
            || self.version == 0
        {
            return malformed("invalid data-version format identity");
        }
        let _ = connector;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyedPublicationDocument {
    /// Standard carrier facts, kept alongside the decoded private record.
    /// Only test publications of a non-view binding have no standard state.
    pub refresh_state: Option<ConnectorMvRefreshState>,
    pub publication_prepared_at_ms: u64,
    pub publication_id: PublicationIdentity,
    pub definition_revision: DocumentRevision,
    pub interpretation_revision: DocumentRevision,
    pub inputs: Vec<PublicationInput>,
    /// Actual policy dependencies in evaluation order, outside B's occurrences.
    pub policy_sources: Vec<PolicySource>,
    pub policy_freshness: PolicyFreshness,
    pub logical_result_rows: Option<u64>,
    /// The exact T snapshot. Its UUID and layout are pinned by this P's B.
    pub state_snapshot: Option<i64>,
}

fn malformed<T>(message: impl Into<String>) -> Result<T, PersistenceCodecError> {
    Err(PersistenceCodecError::MalformedWire(message.into()))
}

pub fn encode_view_interpretation(
    value: &InterpretationDocument,
) -> Result<EncodedDocument, PersistenceCodecError> {
    let mut canonical = value.clone();
    canonicalize_interpretation(&mut canonical);
    validate_interpretation(&canonical)?;
    encode_message(interpretation_to_proto(&canonical))
}

pub fn decode_view_interpretation(
    bytes: &[u8],
) -> Result<InterpretationDocument, PersistenceCodecError> {
    wire::preflight(bytes, wire::Schema::InterpretationDocument)?;
    let dto = proto::InterpretationDocument::decode(bytes)
        .map_err(PersistenceCodecError::ProtobufDecode)?;
    if dto.format_version != Some(VIEW_INTERPRETATION_FORMAT_VERSION) {
        return Err(PersistenceCodecError::UnknownFormatVersion {
            document: "interpretation",
            version: required(dto.format_version, "interpretation.format_version")?,
        });
    }
    let definition = DocumentRevision::try_from_bytes(dto.definition_revision.as_deref().ok_or(
        PersistenceCodecError::MissingField("interpretation.definition_revision"),
    )?)?;
    let value = interpretation_from_proto(dto, definition)?;
    if encode_view_interpretation(&value)?.as_bytes() != bytes {
        return malformed("non-canonical view interpretation");
    }
    Ok(value)
}

const PUBLICATION: u8 = 9;
const AGGREGATE_PUBLICATION: u8 = 10;

fn payload_bytes(
    binding: &BindingDocument,
    facts: &proto::PublicationFacts,
) -> Result<usize, PersistenceCodecError> {
    if binding.view.is_none() {
        return malformed("publication requires a public view binding");
    }
    // Tag, publication identity, optional T snapshot, row count, ordered endpoints and policy facts.
    let fixed = 1 + 16 + 8 * usize::from(binding.active_state_layout().is_some()) + 8;
    fixed.checked_add(facts.encoded_len()).ok_or_else(|| {
        PersistenceCodecError::MalformedWire("publication payload length overflow".into())
    })
}

pub fn encode_publication_payload(
    value: &KeyedPublicationDocument,
    binding: &BindingDocument,
) -> Result<Vec<u8>, PersistenceCodecError> {
    if value.publication_id.as_bytes().len() != 16
        || value.publication_prepared_at_ms > i64::MAX as u64
    {
        return malformed("publication identity or frozen timestamp is invalid");
    }
    let state = value
        .refresh_state
        .as_ref()
        .ok_or(PersistenceCodecError::MissingField(
            "publication.refresh_state",
        ))?;
    let rows = value
        .logical_result_rows
        .ok_or(PersistenceCodecError::MissingField(
            "publication.logical_result_rows",
        ))?;
    let endpoints = MvPublicationInputs::check_projection(binding, &value.inputs, state)
        .map_err(|cause| PersistenceCodecError::MalformedWire(cause.to_string()))?;
    if state.refresh_start_timestamp_ms != value.publication_prepared_at_ms {
        return malformed("private and standard MV refresh times disagree");
    }
    let facts = proto::PublicationFacts {
        inputs: endpoints.into_iter().map(policy::point).collect(),
        policy: Some(policy::encode(
            &value.policy_sources,
            value.policy_freshness,
        )?),
    };
    let mut out = Vec::with_capacity(payload_bytes(binding, &facts)?);
    match (
        value.state_snapshot,
        binding.active_state_layout().is_some(),
    ) {
        (None, false) => out.push(PUBLICATION),
        (Some(snapshot), true) if snapshot > 0 => out.push(AGGREGATE_PUBLICATION),
        _ => return malformed("publication state snapshot does not match its binding layout"),
    }
    out.extend_from_slice(value.publication_id.as_bytes());
    if let Some(snapshot) = value.state_snapshot {
        out.extend_from_slice(&snapshot.to_be_bytes());
    }
    out.extend_from_slice(&rows.to_be_bytes());
    facts.encode(&mut out).expect("Vec has growable capacity");
    Ok(out)
}

pub(crate) fn validate_publication_inputs(
    inputs: &[PublicationInput],
    binding: &BindingDocument,
) -> Result<(), PersistenceCodecError> {
    if inputs.len() != binding.occurrences.len() {
        return malformed("publication occurrence count differs from its binding");
    }
    for (input, occurrence) in inputs.iter().zip(&binding.occurrences) {
        let format = &occurrence.data_version;
        format.validate()?;
        if input.relation_occurrence_id != occurrence.occurrence_id
            || input.object_id != occurrence.object_id
        {
            return malformed("publication input differs from its exact binding occurrence");
        }
        let fact = decode_fact(input.native_data_version.as_bytes())
            .map_err(|e| PersistenceCodecError::MalformedWire(e.to_string()))?;
        if fact.connector != format.connector
            || fact.format != format.name
            || fact.version != format.version
            || fact.value.is_empty()
            || fact.value.len() > usize::from(format.max_value_bytes)
        {
            return malformed("publication input does not match its binding format");
        }
    }
    Ok(())
}

pub fn decode_publication_payload_with_state(
    bytes: &[u8],
    definition_revision: DocumentRevision,
    interpretation_revision: DocumentRevision,
    binding: &BindingDocument,
    state: &ConnectorMvRefreshState,
) -> Result<KeyedPublicationDocument, MvDocumentError> {
    if binding.view.is_none() {
        return Err(MvDocumentError::Contract(
            "standard MV publication requires a native view binding".into(),
        ));
    }
    let mut cursor = Cursor { bytes, at: 0 };
    let aggregate = match (cursor.take(1)?[0], binding.active_state_layout().is_some()) {
        (PUBLICATION, false) => false,
        (AGGREGATE_PUBLICATION, true) => true,
        (PUBLICATION | AGGREGATE_PUBLICATION, _) => {
            return Err(MvDocumentError::Contract(
                "publication state snapshot does not match its binding layout".into(),
            ));
        }
        (version, _) => {
            return Err(PersistenceCodecError::UnknownFormatVersion {
                document: "publication payload",
                version: u32::from(version),
            }
            .into());
        }
    };
    let publication_id = PublicationIdentity::try_new(cursor.take(16)?.to_vec())
        .map_err(PersistenceCodecError::from)?;
    let state_snapshot = aggregate
        .then(|| {
            cursor
                .take(8)
                .map(|bytes| i64::from_be_bytes(bytes.try_into().expect("fixed length")))
        })
        .transpose()?;
    if state_snapshot.is_some_and(|snapshot| snapshot <= 0) {
        return Err(PersistenceCodecError::MalformedWire(
            "invalid private MV state snapshot".into(),
        )
        .into());
    }
    let logical_result_rows = u64::from_be_bytes(cursor.take(8)?.try_into().expect("fixed length"));
    let tail = &bytes[cursor.at..];
    wire::preflight(tail, wire::Schema::PublicationFacts)?;
    let facts =
        proto::PublicationFacts::decode(tail).map_err(PersistenceCodecError::ProtobufDecode)?;
    let (policy_sources, policy_freshness) =
        policy::decode(required(facts.policy, "publication.policy")?)?;
    let endpoints = facts
        .inputs
        .into_iter()
        .map(policy::read_point)
        .collect::<Result<Vec<_>, _>>()?;
    let inputs = MvPublicationInputs::restore(binding, &endpoints)?;
    MvPublicationInputs::check_projection(binding, &inputs, state)?;
    let value = KeyedPublicationDocument {
        refresh_state: Some(state.clone()),
        publication_prepared_at_ms: state.refresh_start_timestamp_ms,
        publication_id,
        definition_revision,
        interpretation_revision,
        inputs,
        policy_sources,
        policy_freshness,
        logical_result_rows: Some(logical_result_rows),
        state_snapshot,
    };
    if encode_publication_payload(&value, binding)? != bytes {
        return Err(
            PersistenceCodecError::MalformedWire("non-canonical publication facts".into()).into(),
        );
    }
    Ok(value)
}
struct Cursor<'a> {
    bytes: &'a [u8],
    at: usize,
}
impl<'a> Cursor<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], PersistenceCodecError> {
        let end = self
            .at
            .checked_add(len)
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| {
                PersistenceCodecError::MalformedWire("truncated publication payload".into())
            })?;
        let out = &self.bytes[self.at..end];
        self.at = end;
        Ok(out)
    }
}

/// Check each protobuf document's canonical structure before DTO conversion.
/// Compact publication structure is checked by `decode_publication_payload_with_state`,
/// which also needs the decoded binding facts.
pub fn preflight_keyed_document_set(
    d: &[u8],
    l: &[u8],
    b: &[u8],
    m: &[u8],
    c: Option<&[u8]>,
) -> Result<(), PersistenceCodecError> {
    for (content, schema) in [
        (d, wire::Schema::DefinitionDocument),
        (l, wire::Schema::InterpretationDocument),
        (b, wire::Schema::BindingDocument),
        (m, wire::Schema::StorageMappingDocument),
    ] {
        wire::preflight(content, schema)?;
    }
    if let Some(content) = c {
        wire::preflight(content, wire::Schema::ConfigurationDocument)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
