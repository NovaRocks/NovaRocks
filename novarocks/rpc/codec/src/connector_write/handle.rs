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

//! Validation of the connector-neutral writer-handle carrier.

use novarocks_connector_types::{ConnectorCodecCategory, ConnectorEncodedPayload};
use novarocks_proto::connector_write as dto;
use prost::Message;

use super::MAX_WRITER_HANDLE_ENCODED_BYTES;
use crate::{FieldPath, ProtocolError, ProtocolErrorKind};

/// A writer handle whose public envelope is structurally valid and bounded.
///
/// The public codec deliberately retains only the connector-neutral envelope.
/// The installed connector binding validates connector, catalog generation and
/// payload category before interpreting the private bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ValidatedWriterHandle {
    connector_payload: ConnectorEncodedPayload,
}

impl ValidatedWriterHandle {
    pub fn parse(raw: dto::ConnectorWriterHandle, path: FieldPath) -> Result<Self, ProtocolError> {
        let encoded_len = raw.encoded_len();
        if encoded_len > MAX_WRITER_HANDLE_ENCODED_BYTES {
            return Err(ProtocolError::new(
                path,
                ProtocolErrorKind::OutOfRange,
                format!(
                    "writer handle encodes to {encoded_len} bytes, over the hard limit {MAX_WRITER_HANDLE_ENCODED_BYTES}"
                ),
            ));
        }
        let connector_payload = crate::connector_common::decode_embedded_connector_payload(
            raw.connector_payload.as_ref(),
            ConnectorCodecCategory::WriteHandle,
            MAX_WRITER_HANDLE_ENCODED_BYTES,
            path.field("connector_payload"),
        )?;
        Ok(Self { connector_payload })
    }

    pub const fn connector_payload(&self) -> &ConnectorEncodedPayload {
        &self.connector_payload
    }

    pub fn into_connector_payload(self) -> ConnectorEncodedPayload {
        self.connector_payload
    }

    /// Rebuild the canonical public protobuf without retaining a second copy.
    pub fn as_proto(&self) -> dto::ConnectorWriterHandle {
        dto::ConnectorWriterHandle {
            connector_payload: Some(crate::connector_common::encode_connector_payload_message(
                &self.connector_payload,
            )),
        }
    }

    pub fn into_proto(self) -> dto::ConnectorWriterHandle {
        dto::ConnectorWriterHandle {
            connector_payload: Some(crate::connector_common::encode_connector_payload_message(
                &self.connector_payload,
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use novarocks_connector_types::{
        CatalogHandle, CatalogName, CatalogVersion, ConnectorEnvelopeHeader, ConnectorName,
    };

    use super::*;

    fn raw(category: ConnectorCodecCategory) -> dto::ConnectorWriterHandle {
        let catalog = CatalogName::try_from_canonical("lake").unwrap();
        let payload = ConnectorEncodedPayload::new(
            ConnectorEnvelopeHeader::new(
                ConnectorName::parse("test").unwrap(),
                CatalogHandle::new(catalog, CatalogVersion::from_bytes([7; 32])),
                category,
            ),
            Bytes::from_static(b"private"),
        );
        dto::ConnectorWriterHandle {
            connector_payload: Some(crate::connector_common::encode_connector_payload_message(
                &payload,
            )),
        }
    }

    #[test]
    fn retains_only_the_validated_connector_payload() {
        let raw = raw(ConnectorCodecCategory::WriteHandle);
        let validated =
            ValidatedWriterHandle::parse(raw.clone(), FieldPath::root("writer_handle")).unwrap();
        assert_eq!(validated.connector_payload().payload().as_ref(), b"private");
        assert_eq!(validated.as_proto(), raw);
    }

    #[test]
    fn rejects_a_missing_payload() {
        let error = ValidatedWriterHandle::parse(
            dto::ConnectorWriterHandle {
                connector_payload: None,
            },
            FieldPath::root("writer_handle"),
        )
        .unwrap_err();
        assert_eq!(error.path().to_string(), "writer_handle.connector_payload");
    }

    #[test]
    fn rejects_a_payload_for_another_category() {
        let error = ValidatedWriterHandle::parse(
            raw(ConnectorCodecCategory::CommitFragment),
            FieldPath::root("writer_handle"),
        )
        .unwrap_err();
        assert_eq!(
            error.path().to_string(),
            "writer_handle.connector_payload.header"
        );
    }
}
