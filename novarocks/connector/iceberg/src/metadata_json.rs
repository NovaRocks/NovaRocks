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

//! Bounded decoding of complete Iceberg metadata and schema documents.
//!
//! A logical field nests several JSON containers. The default Serde limit of
//! 128 containers cannot represent the admitted logical depth of 64. Validate
//! the complete input with the connector's iterative, finitely bounded scanner
//! before decoding the original SDK types. This does not change logical type
//! admission, discard history, or retry a failed parse with another policy.

// Design: ADR-0214 (docs/adr/ADR-0214-iceberg-schema-depth-by-decoder-owner.md)
use crate::rest_protocol::json::{ScanError, validate_document_with_depth};
use novarocks_connector_types::{
    ConnectorError, ConnectorErrorKind, ConnectorTableFormatVersionUnsupported,
};
use serde::Deserialize;

/// Match TableMetadata::read_from for historical and current metadata files.
/// Decoding only the envelope lets the caller retain its own document schema.
pub(crate) fn metadata_bytes(bytes: &[u8]) -> std::io::Result<std::borrow::Cow<'_, [u8]>> {
    use std::io::Read;
    if !bytes.starts_with(&[0x1f, 0x8b]) {
        return Ok(std::borrow::Cow::Borrowed(bytes));
    }
    let mut decoded = Vec::new();
    flate2::read::GzDecoder::new(bytes).read_to_end(&mut decoded)?;
    Ok(std::borrow::Cow::Owned(decoded))
}

/// The physical envelope of the document actually handed to Serde. A further
/// STRUCT level contributes type object + fields array + field object; LIST
/// and MAP (including their permitted defaults) contribute no longer path.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Document {
    /// schema object / fields array / top-level field object.
    Schema,
    /// metadata object / schemas array / schema / fields / field.
    TableMetadata,
    /// response / metadata / schemas / schema / fields / field. Commit and
    /// stage-create responses use the same LoadTableResult wire shape.
    TableResponse,
    /// response / metadata / schemas / schema / fields / field.
    ViewResponse,
}

impl Document {
    pub(crate) const fn max_depth(self) -> usize {
        let envelope = match self {
            Self::Schema => 3,
            Self::TableMetadata => 5,
            Self::TableResponse | Self::ViewResponse => 6,
        };
        envelope + 3 * (novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH - 1)
    }
}

#[derive(Debug)]
pub(crate) enum Error {
    UnsupportedDepth { limit: usize },
    MissingNextRowId,
    Scan(ScanError),
    Json(serde_json::Error),
}

impl Error {
    pub(crate) fn is_unsupported(&self) -> bool {
        matches!(self, Self::UnsupportedDepth { .. })
    }

    pub(crate) fn connector_kind(
        &self,
        invalid: novarocks_connector_types::ConnectorErrorKind,
    ) -> novarocks_connector_types::ConnectorErrorKind {
        match self {
            Self::UnsupportedDepth { .. } => ConnectorErrorKind::Unsupported,
            Self::MissingNextRowId => ConnectorErrorKind::CorruptData,
            Self::Scan(_) | Self::Json(_) => invalid,
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnsupportedDepth { limit } => write!(
                f,
                "Iceberg document exceeds {limit} JSON container levels derived from logical type depth {}; deeper schemas are unsupported",
                novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH
            ),
            Self::MissingNextRowId => {
                f.write_str("Iceberg v3 table metadata is missing next-row-id")
            }
            Self::Scan(error) => error.fmt(f),
            Self::Json(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::UnsupportedDepth { .. } | Self::MissingNextRowId => None,
            Self::Scan(error) => Some(error),
            Self::Json(error) => Some(error),
        }
    }
}

pub(crate) fn from_slice_document<'de, T: Deserialize<'de>>(
    bytes: &'de [u8],
    document: Document,
) -> Result<T, Error> {
    let limit = document.max_depth();
    validate_document_with_depth(bytes, limit).map_err(|error| match error {
        ScanError::NestingTooDeep { .. } => Error::UnsupportedDepth { limit },
        other => Error::Scan(other),
    })?;
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    // The iterative scanner authorizes precisely this document's finite
    // container geometry before the original SDK decoder runs once.
    decoder.disable_recursion_limit();
    let value = T::deserialize(&mut decoder).map_err(|error| {
        if table_header(bytes, document)
            .is_some_and(|header| header.format_version == 3 && !header.next_row_id_present)
        {
            Error::MissingNextRowId
        } else {
            Error::Json(error)
        }
    })?;
    decoder.end().map_err(Error::Json)?;
    Ok(value)
}

/// Classify an already structurally validated table document which could not
/// be decoded by the SDK.
pub(crate) fn future_table_format_error(
    error: &Error,
    bytes: &[u8],
    document: Document,
) -> Option<ConnectorError> {
    if !matches!(error, Error::Json(_)) {
        return None;
    }

    let version = table_header(bytes, document)?.format_version;
    (version > 3).then(|| {
        ConnectorError::from_domain(
            ConnectorErrorKind::Unsupported,
            ConnectorTableFormatVersionUnsupported(version),
        )
    })
}

#[derive(Deserialize)]
struct TableHeader {
    #[serde(rename = "format-version")]
    format_version: u64,
    #[serde(rename = "next-row-id", default, deserialize_with = "field_present")]
    next_row_id_present: bool,
}

fn field_present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    let _ = serde::de::IgnoredAny::deserialize(deserializer)?;
    Ok(true)
}

fn table_header(bytes: &[u8], document: Document) -> Option<TableHeader> {
    #[derive(Deserialize)]
    struct TableEnvelope {
        metadata: TableHeader,
    }

    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    decoder.disable_recursion_limit(); // The original scanner already bounded this document.
    match document {
        Document::Schema | Document::ViewResponse => None,
        Document::TableMetadata => TableHeader::deserialize(&mut decoder).ok(),
        Document::TableResponse => Some(TableEnvelope::deserialize(&mut decoder).ok()?.metadata),
    }
}

/// Connector-private schema re-parsing, including field/default projections.
/// Outer table documents must select their own envelope explicitly.
pub(crate) fn from_slice<'de, T: Deserialize<'de>>(bytes: &'de [u8]) -> Result<T, Error> {
    from_slice_document(bytes, Document::Schema)
}

pub(crate) fn from_str<'de, T: Deserialize<'de>>(text: &'de str) -> Result<T, Error> {
    from_slice(text.as_bytes())
}

pub(crate) fn from_metadata_str<'de, T: Deserialize<'de>>(text: &'de str) -> Result<T, Error> {
    from_slice_document(text.as_bytes(), Document::TableMetadata)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg::spec::{
        FormatVersion, NestedField, PartitionSpec, PrimitiveType, Schema, SortOrder, StructType,
        TableMetadata, TableMetadataBuilder, Type,
    };
    use std::{collections::HashMap, sync::Arc};

    #[test]
    fn only_v3_table_metadata_requires_next_row_id() {
        for version in [FormatVersion::V1, FormatVersion::V2, FormatVersion::V3] {
            let schema = Schema::builder()
                .with_fields(vec![Arc::new(NestedField::optional(
                    1,
                    "id",
                    PrimitiveType::Long.into(),
                ))])
                .build()
                .unwrap();
            let metadata = TableMetadataBuilder::new(
                schema,
                PartitionSpec::unpartition_spec(),
                SortOrder::unsorted_order(),
                "file:///table".to_owned(),
                version,
                HashMap::new(),
            )
            .unwrap()
            .build()
            .unwrap()
            .metadata;
            let mut document = serde_json::to_value(metadata).unwrap();
            let present = document.as_object_mut().unwrap().remove("next-row-id");
            let decoded = from_metadata_str::<TableMetadata>(&document.to_string());
            match version {
                FormatVersion::V3 => {
                    assert!(present.is_some());
                    let error = decoded.unwrap_err();
                    assert!(matches!(error, Error::MissingNextRowId));
                    assert_eq!(
                        error.connector_kind(ConnectorErrorKind::Unavailable),
                        ConnectorErrorKind::CorruptData
                    );
                    assert!(error.to_string().contains("next-row-id"));
                    document["next-row-id"] = serde_json::Value::Null;
                    assert!(matches!(
                        from_metadata_str::<TableMetadata>(&document.to_string()),
                        Err(Error::Json(_))
                    ));
                }
                FormatVersion::V1 | FormatVersion::V2 => {
                    assert!(present.is_none());
                    assert_eq!(decoded.unwrap().format_version(), version);
                }
            }
        }
    }

    #[test]
    fn future_table_versions_are_classified_from_the_original_field() {
        for (document, body) in [
            (
                Document::TableMetadata,
                br#"{"format-version":4,"unparsed":true}"#.as_slice(),
            ),
            (
                Document::TableResponse,
                br#"{"metadata":{"format-version":4,"unparsed":true}}"#.as_slice(),
            ),
        ] {
            let error = from_slice_document::<u64>(body, document).unwrap_err();
            let classified = future_table_format_error(&error, body, document).unwrap();
            assert_eq!(classified.kind(), ConnectorErrorKind::Unsupported);
            assert!(classified.message().contains("version 4"));
        }
    }

    #[test]
    fn complete_metadata_preserves_depth64_in_current_and_retained_history() {
        let mut ty = Type::Primitive(PrimitiveType::Int);
        for id in (2..=64).rev() {
            ty = Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                id,
                format!("n{id}"),
                ty,
            ))]));
        }
        let deep = Schema::builder()
            .with_schema_id(0)
            .with_fields(vec![Arc::new(NestedField::optional(1, "deep", ty))])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            deep,
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "file:///metadata-json-depth64".to_owned(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let encoded = serde_json::to_vec(&metadata).unwrap();
        // Establish that the regression really crosses Serde's physical
        // container limit, independently of the connector decoder.
        assert!(serde_json::from_slice::<TableMetadata>(&encoded).is_err());
        let decoded: TableMetadata =
            from_slice_document(&encoded, Document::TableMetadata).unwrap();
        assert_eq!(decoded.current_schema(), metadata.current_schema());
        let shallow = Schema::builder()
            .with_schema_id(1)
            .with_fields(vec![Arc::new(NestedField::optional(
                65,
                "id",
                PrimitiveType::Int.into(),
            ))])
            .build()
            .unwrap();
        let historical = metadata
            .into_builder(None)
            .add_current_schema(shallow)
            .unwrap()
            .build()
            .unwrap()
            .metadata;
        let historical_json = serde_json::to_string(&historical).unwrap();
        let decoded: TableMetadata = from_metadata_str(&historical_json).unwrap();
        assert!(decoded.current_schema().field_by_name("deep").is_none());
        assert!(
            decoded
                .schemas_iter()
                .any(|schema| schema.field_by_name("deep").is_some())
        );
        assert_eq!(decoded, historical);
    }

    #[test]
    fn each_document_envelope_accepts_its_derived_limit_and_refuses_one_more() {
        for document in [
            Document::Schema,
            Document::TableMetadata,
            Document::TableResponse,
        ] {
            let limit = document.max_depth();
            let nested = |depth| format!("{}0{}", "[".repeat(depth), "]".repeat(depth));
            from_slice_document::<serde::de::IgnoredAny>(nested(limit).as_bytes(), document)
                .unwrap();
            let error = from_slice_document::<serde::de::IgnoredAny>(
                nested(limit + 1).as_bytes(),
                document,
            )
            .unwrap_err();
            assert!(error.is_unsupported());
            assert_eq!(
                error.connector_kind(novarocks_connector_types::ConnectorErrorKind::CorruptData),
                novarocks_connector_types::ConnectorErrorKind::Unsupported
            );
        }
    }

    // Runs on the ordinary Tokio worker stack, without a test-only stack-size
    // override. Decode, SDK traversal, Debug and destruction all run there.
    // The Iceberg owner maintains this correctness contract when SDK/Serde
    // recursion changes; release probes use this same input and entrypoint.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn deepest_sdk_documents_decode_traverse_debug_and_drop_on_runtime_worker() {
        tokio::spawn(async { exercise_deepest_sdk_documents() })
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn deepest_sdk_documents_decode_traverse_debug_and_drop_on_catalog_bridge() {
        let bridge =
            crate::resources::IcebergCatalogRuntime::new(tokio::runtime::Handle::current());
        bridge
            .block_on(async { exercise_deepest_sdk_documents() })
            .unwrap();
    }

    fn exercise_deepest_sdk_documents() {
        let mut ty = Type::Primitive(PrimitiveType::Int);
        for id in (2..=64).rev() {
            ty = Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                id,
                format!("n{id}"),
                ty,
            ))]));
        }
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(NestedField::optional(1, "deep", ty))])
            .build()
            .unwrap();
        let metadata = TableMetadataBuilder::new(
            schema.clone(),
            PartitionSpec::unpartition_spec(),
            SortOrder::unsorted_order(),
            "file:///maximum-json-documents".to_owned(),
            FormatVersion::V2,
            HashMap::new(),
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata;
        let schema_bytes = serde_json::to_vec(&schema).unwrap();
        let metadata_bytes = serde_json::to_vec(&metadata).unwrap();
        let response = crate::rest_protocol::wire::LoadTableResult {
            metadata_location: Some("file:///maximum-json-documents/v1.metadata.json".to_owned()),
            metadata,
            config: HashMap::new(),
            storage_credentials: None,
        };
        let response_bytes = serde_json::to_vec(&response).unwrap();
        for (bytes, document) in [
            (&schema_bytes, Document::Schema),
            (&metadata_bytes, Document::TableMetadata),
            (&response_bytes, Document::TableResponse),
        ] {
            validate_document_with_depth(bytes, document.max_depth()).unwrap();
            assert!(matches!(
                validate_document_with_depth(bytes, document.max_depth() - 1),
                Err(ScanError::NestingTooDeep { .. })
            ));
        }
        let decoded_schema: Schema = from_slice(&schema_bytes).unwrap();
        let decoded_metadata: TableMetadata =
            from_slice_document(&metadata_bytes, Document::TableMetadata).unwrap();
        let decoded_response: crate::rest_protocol::wire::LoadTableResult =
            from_slice_document(&response_bytes, Document::TableResponse).unwrap();
        assert_eq!(decoded_schema, schema);
        assert_eq!(decoded_metadata.current_schema().as_ref(), &schema);
        assert_eq!(decoded_response, response);
        assert!(
            !format!("{decoded_schema:?} {decoded_metadata:?} {decoded_response:?}").is_empty()
        );
        drop((
            decoded_schema,
            decoded_metadata,
            decoded_response,
            response,
            schema,
        ));
    }

    #[test]
    fn malformed_or_overdeep_documents_never_reach_a_permissive_retry() {
        let overdeep = format!(
            "{}0{}",
            "[".repeat(Document::Schema.max_depth() + 1),
            "]".repeat(Document::Schema.max_depth() + 1)
        );
        assert!(from_str::<serde_json::Value>(&overdeep).is_err());
        assert!(from_str::<serde_json::Value>("{} {}").is_err());
        assert!(from_str::<serde_json::Value>("{\"x\":[}").is_err());
        assert!(from_str::<Schema>(r#"{"type":"struct","fields":"wrong"}"#).is_err());
    }
}
