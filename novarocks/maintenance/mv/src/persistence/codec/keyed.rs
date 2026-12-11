// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file distributed
// with this work for additional information regarding copyright ownership.
// The ASF licenses this file to you under the Apache License, Version 2.0.

//! MV binding and compact publication codecs. Payloads never carry provider I/O.

use super::*;
use crate::persistence::documents::MvDocumentError;
use crate::persistence::exact_revision::{decode_fact, encode_fact_parts};
use crate::persistence::identity::{NativeDataVersion, PublicationIdentity};
use crate::persistence::publication_facts::MvPublicationInputs;
use novarocks_connector_api::connector::ConnectorMvRefreshState;
use novarocks_connector_types::{ConnectorProviderId, ConnectorSemanticFact};

pub const KEYED_INTERPRETATION_FORMAT_VERSION: u32 = 3;
pub const VIEW_INTERPRETATION_FORMAT_VERSION: u32 = 5;
pub use super::binding_codec::{
    AGGREGATE_BINDING_FORMAT_VERSION, BINDING_FORMAT_VERSION, VIEW_BINDING_FORMAT_VERSION,
    decode_binding, encode_binding,
};
pub use super::binding_model::BindingDocument;
pub const MAX_DATA_VERSION_BYTES: u16 = 256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataVersionFormat {
    pub provider: String,
    pub name: String,
    pub version: u16,
    pub max_value_bytes: u16,
}
impl DataVersionFormat {
    /// The bound must come from the provider's format declaration, never the
    /// observed value length or a guessed global maximum.
    pub fn from_fact(
        fact: &ConnectorSemanticFact,
        declared_max: u16,
    ) -> Result<Self, PersistenceCodecError> {
        if fact.declared_max_value_bytes() != Some(declared_max) {
            return malformed("data-version maximum differs from the provider format declaration");
        }
        let value = Self {
            provider: fact.provider().as_str().into(),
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
                "provider data-version format has no declared maximum".into(),
            )
        })?;
        Self::from_fact(fact, maximum)
    }
    pub(super) fn to_proto(&self) -> proto::DataVersionFormat {
        proto::DataVersionFormat {
            provider: Some(self.provider.clone()),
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
            provider: required(value.provider, "binding.data_version.provider")?,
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
        let provider = ConnectorProviderId::parse(&self.provider)
            .map_err(|e| PersistenceCodecError::MalformedWire(e.to_string()))?;
        if self.name.is_empty()
            || self.name.len() > 128
            || !self.name.is_ascii()
            || self.version == 0
        {
            return malformed("invalid data-version format identity");
        }
        let _ = provider;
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
    pub logical_result_rows: Option<u64>,
    /// The exact T snapshot. Its UUID and layout are pinned by this P's B.
    pub state_snapshot: Option<i64>,
}

fn malformed<T>(message: impl Into<String>) -> Result<T, PersistenceCodecError> {
    Err(PersistenceCodecError::MalformedWire(message.into()))
}

pub fn encode_keyed_interpretation(
    value: &InterpretationDocument,
) -> Result<EncodedDocument, PersistenceCodecError> {
    let mut canonical = value.clone();
    canonicalize_interpretation(&mut canonical);
    validate_interpretation(&canonical)?;
    encode_message(interpretation_to_proto(&canonical))
}
pub fn decode_keyed_interpretation(
    bytes: &[u8],
) -> Result<InterpretationDocument, PersistenceCodecError> {
    wire::preflight(bytes, wire::Schema::InterpretationDocument)?;
    let dto = proto::InterpretationDocument::decode(bytes)
        .map_err(PersistenceCodecError::ProtobufDecode)?;
    if dto.format_version != Some(KEYED_INTERPRETATION_FORMAT_VERSION) {
        return Err(PersistenceCodecError::UnknownFormatVersion {
            document: "interpretation",
            version: required(dto.format_version, "interpretation.format_version")?,
        });
    }
    let definition = DocumentRevision::try_from_bytes(dto.definition_revision.as_deref().ok_or(
        PersistenceCodecError::MissingField("interpretation.definition_revision"),
    )?)?;
    let value = interpretation_from_proto(dto, definition)?;
    if encode_keyed_interpretation(&value)?.as_bytes() != bytes {
        return malformed("non-canonical keyed interpretation");
    }
    Ok(value)
}

pub fn encode_view_interpretation(
    value: &InterpretationDocument,
) -> Result<EncodedDocument, PersistenceCodecError> {
    let mut canonical = value.clone();
    canonicalize_interpretation(&mut canonical);
    validate_interpretation(&canonical)?;
    let mut dto = interpretation_to_proto(&canonical);
    dto.format_version = Some(VIEW_INTERPRETATION_FORMAT_VERSION);
    encode_message(dto)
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

pub fn maximum_publication_payload_bytes(
    binding: &BindingDocument,
) -> Result<usize, PersistenceCodecError> {
    if binding.view.is_some() {
        return Ok(1
            + 16
            + 8
            + if binding.aggregate_state.is_some() {
                8
            } else {
                0
            });
    }
    let mut bytes = 1usize + 16 + 8 + 1 + 8 + 2;
    if binding.aggregate_state.is_some() {
        bytes += std::mem::size_of::<i64>();
    }
    if binding.occurrences.len() > u16::MAX as usize {
        return malformed("too many publication occurrences");
    }
    for occurrence in &binding.occurrences {
        let format = &occurrence.data_version;
        format.validate()?;
        bytes = bytes
            .checked_add(2 + usize::from(format.max_value_bytes))
            .ok_or_else(|| {
                PersistenceCodecError::MalformedWire("publication size overflow".into())
            })?;
    }
    Ok(bytes)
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
    let mut out = Vec::with_capacity(maximum_publication_payload_bytes(binding)?);
    if binding.view.is_some() {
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
        let exact = MvPublicationInputs::from_refresh_state(binding, state)
            .map_err(|cause| PersistenceCodecError::MalformedWire(cause.to_string()))?;
        if exact.inputs() != value.inputs
            || state.refresh_start_timestamp_ms != value.publication_prepared_at_ms
        {
            return malformed("private and standard MV publication inputs disagree");
        }
        match (value.state_snapshot, binding.aggregate_state.is_some()) {
            (None, false) => out.push(3),
            (Some(snapshot), true) if snapshot > 0 => out.push(4),
            _ => return malformed("publication state snapshot does not match its binding layout"),
        }
        out.extend_from_slice(value.publication_id.as_bytes());
        if let Some(snapshot) = value.state_snapshot {
            out.extend_from_slice(&snapshot.to_be_bytes());
        }
        out.extend_from_slice(&rows.to_be_bytes());
        return Ok(out);
    }
    match (value.state_snapshot, binding.aggregate_state.is_some()) {
        (None, false) => out.push(1),
        (Some(snapshot), true) => {
            out.push(2);
            out.extend_from_slice(&snapshot.to_be_bytes());
        }
        _ => return malformed("publication state snapshot does not match its binding layout"),
    }
    out.extend_from_slice(value.publication_id.as_bytes());
    out.extend_from_slice(&(value.publication_prepared_at_ms as i64).to_be_bytes());
    out.push(u8::from(value.logical_result_rows.is_some()));
    if let Some(rows) = value.logical_result_rows {
        out.extend_from_slice(&rows.to_be_bytes());
    }
    out.extend_from_slice(&(value.inputs.len() as u16).to_be_bytes());
    for_each_publication_input(&value.inputs, binding, |fact| {
        out.extend_from_slice(&(fact.len() as u16).to_be_bytes());
        out.extend_from_slice(fact);
    })?;
    Ok(out)
}

pub(crate) fn validate_publication_inputs(
    inputs: &[PublicationInput],
    binding: &BindingDocument,
) -> Result<(), PersistenceCodecError> {
    for_each_publication_input(inputs, binding, |_| {})
}

fn for_each_publication_input(
    inputs: &[PublicationInput],
    binding: &BindingDocument,
    mut consume: impl FnMut(&[u8]),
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
        if fact.provider != format.provider
            || fact.format != format.name
            || fact.version != format.version
            || fact.value.is_empty()
            || fact.value.len() > usize::from(format.max_value_bytes)
        {
            return malformed("publication input does not match its binding format");
        }
        consume(&fact.value);
    }
    Ok(())
}

pub fn decode_publication_payload(
    bytes: &[u8],
    definition_revision: DocumentRevision,
    interpretation_revision: DocumentRevision,
    binding: &BindingDocument,
) -> Result<KeyedPublicationDocument, PersistenceCodecError> {
    if binding.view.is_some() {
        return malformed("native MV publication requires its standard refresh-state");
    }
    if bytes.len() > maximum_publication_payload_bytes(binding)? {
        return malformed("publication payload exceeds its declared binding size");
    }
    let mut cursor = Cursor { bytes, at: 0 };
    let state_snapshot = match (cursor.take(1)?[0], binding.aggregate_state.is_some()) {
        (1, false) => None,
        (2, true) => Some(i64::from_be_bytes(cursor.take(8)?.try_into().unwrap())),
        (1 | 2, _) => {
            return malformed("publication state snapshot does not match its binding layout");
        }
        (version, _) => {
            return Err(PersistenceCodecError::UnknownFormatVersion {
                document: "publication payload",
                version: u32::from(version),
            });
        }
    };
    let publication_id = PublicationIdentity::try_new(cursor.take(16)?.to_vec())?;
    let frozen = i64::from_be_bytes(cursor.take(8)?.try_into().unwrap());
    if frozen < 0 {
        return malformed("negative publication frozen timestamp");
    }
    let logical_result_rows = match cursor.take(1)?[0] {
        0 => None,
        1 => Some(u64::from_be_bytes(cursor.take(8)?.try_into().unwrap())),
        _ => return malformed("invalid publication row-presence byte"),
    };
    let count = usize::from(u16::from_be_bytes(cursor.take(2)?.try_into().unwrap()));
    if count != binding.occurrences.len() {
        return malformed("publication occurrence count differs from its binding");
    }
    let mut inputs = Vec::with_capacity(count);
    for occurrence in &binding.occurrences {
        let format = &occurrence.data_version;
        format.validate()?;
        let len = usize::from(u16::from_be_bytes(cursor.take(2)?.try_into().unwrap()));
        if len == 0 || len > usize::from(format.max_value_bytes) || len > 256 {
            return malformed("publication input exceeds its declared format maximum");
        }
        let raw = cursor.take(len)?;
        let encoded = encode_fact_parts(&format.provider, &format.name, format.version, raw)
            .map_err(|e| PersistenceCodecError::MalformedWire(e.to_string()))?;
        inputs.push(PublicationInput {
            relation_occurrence_id: occurrence.occurrence_id,
            object_id: occurrence.object_id.clone(),
            native_data_version: NativeDataVersion::try_new(encoded)?,
        });
    }
    if cursor.at != bytes.len() {
        return malformed("trailing publication payload bytes");
    }
    Ok(KeyedPublicationDocument {
        refresh_state: None,
        publication_prepared_at_ms: frozen as u64,
        publication_id,
        definition_revision,
        interpretation_revision,
        inputs,
        logical_result_rows,
        state_snapshot,
    })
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
    let aggregate = match (cursor.take(1)?[0], binding.aggregate_state.is_some()) {
        (3, false) => false,
        (4, true) => true,
        (3 | 4, _) => {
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
    if cursor.at != bytes.len() {
        return Err(PersistenceCodecError::MalformedWire(
            "trailing publication payload bytes".into(),
        )
        .into());
    }
    let inputs = MvPublicationInputs::from_refresh_state(binding, state)?;
    Ok(KeyedPublicationDocument {
        refresh_state: Some(state.clone()),
        publication_prepared_at_ms: state.refresh_start_timestamp_ms,
        publication_id,
        definition_revision,
        interpretation_revision,
        inputs: inputs.inputs().to_vec(),
        logical_result_rows: Some(logical_result_rows),
        state_snapshot,
    })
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
/// Compact publication structure is checked by `decode_publication_payload`,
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
mod tests {
    use super::*;
    use crate::persistence::test_support::MvDocumentFixture;
    use novarocks_connector_types::ConnectorExactSemanticRevision;
    fn fixture() -> (BindingDocument, KeyedPublicationDocument) {
        let f = MvDocumentFixture::new();
        let mut inputs = Vec::new();
        for d in &f.binding.occurrences {
            let data = ConnectorExactSemanticRevision::try_from_table_object_and_snapshot(
                ConnectorProviderId::parse("iceberg").unwrap(),
                &crate::persistence::exact_revision::restore_persisted_object(&d.object_id)
                    .unwrap(),
                Some(17),
            )
            .unwrap();
            let (_, v) =
                crate::persistence::exact_revision::persist_exact_connector_revision(&data)
                    .unwrap();
            inputs.push(PublicationInput {
                relation_occurrence_id: d.occurrence_id,
                object_id: d.object_id.clone(),
                native_data_version: v,
            });
        }
        (
            f.binding,
            KeyedPublicationDocument {
                refresh_state: None,
                publication_prepared_at_ms: 42,
                publication_id: PublicationIdentity::try_new(vec![0x11; 16]).unwrap(),
                definition_revision: DocumentRevision::try_from_bytes(&[1; 32]).unwrap(),
                interpretation_revision: DocumentRevision::try_from_bytes(&[2; 32]).unwrap(),
                inputs,
                logical_result_rows: Some(7),
                state_snapshot: None,
            },
        )
    }
    #[test]
    fn binding_and_compact_publication_roundtrip_with_exact_fact_identities() {
        let (b, p) = fixture();
        let encoded = encode_binding(&b).unwrap();
        assert_eq!(&encoded.as_bytes()[..2], &[8, 2]);
        assert_eq!(decode_binding(encoded.as_bytes()).unwrap(), b);
        let bytes = encode_publication_payload(&p, &b).unwrap();
        assert_eq!(
            hex::encode(&bytes),
            "0111111111111111111111111111111111000000000000002a010000000000000007000200090100000000000000110009010000000000000011"
        );
        assert_eq!(&bytes[..17], &[vec![1], vec![0x11; 16]].concat());
        assert_eq!(&bytes[17..25], &42i64.to_be_bytes());
        assert_eq!(
            decode_publication_payload(
                &bytes,
                p.definition_revision,
                p.interpretation_revision,
                &b
            )
            .unwrap(),
            p
        );
    }

    #[test]
    fn historical_binding_preserves_exact_nested_iceberg_source_type() {
        use novarocks_connector_types::{
            IcebergSourcePrimitive as Primitive, IcebergSourceTypeNode as Node, ProviderSourceType,
        };

        // A format-v2 binding carries an independently encoded source-type v1 fact.
        let bytes = hex::decode(concat!(
            "08021a9303080112036963651a0264622201742a017432354e524d56464354310007696365626572670019636f6e6e65",
            "63746f722d7461626c652d6f626a6563742d6964000100057461626c65380142240a07696365626572671215636f6e6e",
            "6563746f722d736e617073686f742d6964180120094a354e524d56464354310007696365626572670019636f6e6e6563",
            "746f722d7461626c652d6f626a6563742d6964000100057461626c65520570617468735a057479706573620c6465636c",
            "61726174696f6e736ac1010a0f0a010a1001180222067265636f726412ab01000000000000001d6e6f7661726f636b73",
            "2e696365626572672e736f757263652d7479706500000001000000000000000800000002000000030000000300000029",
            "00000000000000047575696401000000010000000e000000030000002a00000000000000056669786564000000000400",
            "00002b00000000010000000f0000000000000010000000030000002c0000000000000005707269636501000000010000",
            "000600000012000000021801720a6f6363757272656e6365220f080012067265636f72641a03726f7732660a205dcd23",
            "dce7354508eab09d07ab486330c555601f0cdd1285814485782bbe857812209356337f94ab866c177d632953722400c5",
            "104c9682605e619d9c488bbb0ea9451a20165ee6a2e97f8afc65ae70ccea3f987e9dc33b4f5a6b9cae1a723820b9b92f",
            "63",
        ))
        .unwrap();
        let binding = decode_binding(&bytes).unwrap();
        assert_eq!(binding.format_version(), BINDING_FORMAT_VERSION);
        let path = &binding.occurrences[0].paths[0];
        assert!(path.nodes[0].required);
        let ProviderSourceType::Iceberg(source) = &path.leaf_type;
        assert_eq!(
            source.nodes(),
            &[
                Node::Struct { field_count: 3 },
                Node::Field {
                    id: 41,
                    name: "uuid".into(),
                    required: true
                },
                Node::Primitive(Primitive::Uuid),
                Node::Field {
                    id: 42,
                    name: "fixed".into(),
                    required: false
                },
                Node::List {
                    element_id: 43,
                    element_required: false
                },
                Node::Primitive(Primitive::Fixed(16)),
                Node::Field {
                    id: 44,
                    name: "price".into(),
                    required: true
                },
                Node::Primitive(Primitive::Decimal {
                    precision: 18,
                    scale: 2
                }),
            ],
        );
        assert_eq!(encode_binding(&binding).unwrap().as_bytes(), bytes);
    }

    #[test]
    fn compact_publication_rejects_truncation_trailing_presence_and_occurrence_mismatch() {
        let (b, p) = fixture();
        let bytes = encode_publication_payload(&p, &b).unwrap();
        for end in 0..bytes.len() {
            assert!(
                decode_publication_payload(
                    &bytes[..end],
                    p.definition_revision,
                    p.interpretation_revision,
                    &b
                )
                .is_err()
            );
        }
        let mut bad = bytes.clone();
        bad.push(0);
        assert!(
            decode_publication_payload(&bad, p.definition_revision, p.interpretation_revision, &b)
                .is_err()
        );
        let mut bad = bytes.clone();
        bad[25] = 2;
        assert!(
            decode_publication_payload(&bad, p.definition_revision, p.interpretation_revision, &b)
                .is_err()
        );
        let mut bad = bytes;
        bad[34..36].copy_from_slice(&0u16.to_be_bytes());
        assert!(
            decode_publication_payload(&bad, p.definition_revision, p.interpretation_revision, &b)
                .is_err()
        );
    }
    #[test]
    fn binding_rejects_unknown_duplicate_and_oversized_format_fields() {
        let (mut b, _) = fixture();
        b.occurrences[0].data_version.max_value_bytes = 257;
        assert!(encode_binding(&b).is_err());
        let (b, _) = fixture();
        let mut bytes = encode_binding(&b).unwrap().into_bytes();
        bytes.extend_from_slice(&[8, 1]);
        assert!(decode_binding(&bytes).is_err());
        assert!(decode_binding(&[8, 2]).is_err());
    }
}
