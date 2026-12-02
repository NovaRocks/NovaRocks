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

//! Codec for one admitted catalog manifest page on the Backend control endpoint.

use std::num::NonZeroUsize;

use novarocks_execution_contract::{CatalogManifest, CatalogManifestPage, CatalogManifestRoot};
use novarocks_proto_models::novarocks as wire;
use novarocks_types::BackendProcessId as DomainBackendProcessId;
use prost::Message;

use crate::membership::{BackendProcessId, decode_catalog_manifest_root, required_process_id};
use crate::{FieldPath, ProtocolError, ProtocolErrorKind};

const REQUEST: &str = "fetch_catalog_manifest_page_request";
const RESPONSE: &str = "fetch_catalog_manifest_page_response";
const ENTRIES_TAG: u32 = 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CatalogManifestPageRequest {
    process_id: DomainBackendProcessId,
    root: CatalogManifestRoot,
    offset: u64,
    maximum_response_bytes: NonZeroUsize,
}

impl CatalogManifestPageRequest {
    /// The grant covers the complete protobuf reply, in the same units as the
    /// Native listener message limit. Authentication and transport admission
    /// remain with the original role endpoints.
    pub const fn new(
        process_id: DomainBackendProcessId,
        root: CatalogManifestRoot,
        offset: u64,
        maximum_response_bytes: NonZeroUsize,
    ) -> Self {
        Self {
            process_id,
            root,
            offset,
            maximum_response_bytes,
        }
    }

    pub fn parse(raw: wire::FetchCatalogManifestPageRequest) -> Result<Self, ProtocolError> {
        let path = FieldPath::root(REQUEST);
        let process_id = required_process_id(
            &raw.expected_process_id,
            path.clone().field("expected_process_id"),
        )?;
        let root =
            decode_catalog_manifest_root(&raw.expected_root, path.clone().field("expected_root"))?;
        let maximum_response_bytes = usize::try_from(raw.maximum_response_bytes)
            .ok()
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| {
                ProtocolError::new(
                    path.field("maximum_response_bytes"),
                    ProtocolErrorKind::OutOfRange,
                    "catalog manifest page requires a positive response byte grant representable on this host",
                )
            })?;
        Ok(Self::new(
            process_id,
            root,
            raw.offset,
            maximum_response_bytes,
        ))
    }

    pub fn to_proto(self) -> wire::FetchCatalogManifestPageRequest {
        wire::FetchCatalogManifestPageRequest {
            expected_process_id: Some(
                BackendProcessId::from_domain(self.process_id)
                    .as_proto()
                    .clone(),
            ),
            expected_root: self.root.as_bytes().to_vec(),
            offset: self.offset,
            maximum_response_bytes: self.maximum_response_bytes.get() as u64,
        }
    }

    pub const fn process_id(self) -> DomainBackendProcessId {
        self.process_id
    }

    pub const fn maximum_response_bytes(self) -> usize {
        self.maximum_response_bytes.get()
    }

    /// Slice the actual process's frozen manifest using the stricter of the
    /// caller's byte grant and the local control listener's response ceiling.
    pub fn respond(
        self,
        process_id: DomainBackendProcessId,
        manifest: &CatalogManifest,
        local_response_maximum: usize,
    ) -> Result<CatalogManifestPageResponse, ProtocolError> {
        let path = FieldPath::root(REQUEST);
        if self.process_id != process_id {
            return Err(ProtocolError::new(
                path.field("expected_process_id"),
                ProtocolErrorKind::Conflict,
                "catalog manifest request names a different backend process",
            ));
        }
        if self.root != manifest.root() {
            return Err(ProtocolError::new(
                path.field("expected_root"),
                ProtocolErrorKind::Conflict,
                "catalog manifest request root differs from this backend's commitment",
            ));
        }

        let full = manifest
            .page(process_id, self.offset, usize::MAX)
            .map_err(|error| {
                ProtocolError::new(
                    path.field("offset"),
                    ProtocolErrorKind::OutOfRange,
                    error.to_string(),
                )
            })?;
        let limit = self
            .maximum_response_bytes
            .get()
            .min(local_response_maximum);
        let mut raw = wire::FetchCatalogManifestPageResponse {
            process_id: Some(BackendProcessId::from_domain(process_id).as_proto().clone()),
            root: self.root.as_bytes().to_vec(),
            offset: full.offset,
            entries: Vec::new(),
            last: true,
        };
        let mut payload = full.bytes;
        if !fits(raw.encoded_len(), payload.len(), limit) {
            raw.last = false;
            let available = limit.saturating_sub(raw.encoded_len());
            // A non-final page must deliver at least one byte and leave at
            // least one byte in the immutable stream for the next page.
            let length = largest_payload(available, payload.len().saturating_sub(1));
            if length == 0 {
                return Err(response_capacity(
                    "a valid catalog manifest page cannot fit the admitted response byte budget",
                ));
            }
            payload = &payload[..length];
        }
        raw.entries = payload.to_vec();
        debug_assert!(raw.encoded_len() <= limit);
        Ok(CatalogManifestPageResponse {
            process_id,
            root: self.root,
            raw,
        })
    }
}

#[derive(Debug)]
pub struct CatalogManifestPageResponse {
    process_id: DomainBackendProcessId,
    root: CatalogManifestRoot,
    raw: wire::FetchCatalogManifestPageResponse,
}

impl CatalogManifestPageResponse {
    /// A caller also applies the granted byte ceiling to the actual frame
    /// at the transport boundary. The protobuf length check covers the
    /// canonical reply represented by this decoded DTO.
    pub fn parse_for_request(
        raw: wire::FetchCatalogManifestPageResponse,
        request: CatalogManifestPageRequest,
    ) -> Result<Self, ProtocolError> {
        if raw.encoded_len() > request.maximum_response_bytes.get() {
            return Err(response_capacity(
                "catalog manifest response exceeds the admitted protobuf byte budget",
            ));
        }
        let path = FieldPath::root(RESPONSE);
        let process_id = required_process_id(&raw.process_id, path.clone().field("process_id"))?;
        let root = decode_catalog_manifest_root(&raw.root, path.clone().field("root"))?;
        for (matches, field) in [
            (process_id == request.process_id, "process_id"),
            (root == request.root, "root"),
            (raw.offset == request.offset, "offset"),
        ] {
            if !matches {
                return Err(ProtocolError::new(
                    path.field(field),
                    ProtocolErrorKind::InconsistentFields,
                    "catalog manifest response does not match its request",
                ));
            }
        }
        if raw.entries.is_empty() && (!raw.last || raw.offset != 0) {
            return Err(ProtocolError::new(
                path.field("entries"),
                ProtocolErrorKind::InvalidValue,
                "only the terminal page of an empty catalog manifest can omit entries",
            ));
        }
        if raw.offset.checked_add(raw.entries.len() as u64).is_none() {
            return Err(ProtocolError::new(
                path.field("offset"),
                ProtocolErrorKind::OutOfRange,
                "catalog manifest response extends past the byte offset range",
            ));
        }
        Ok(Self {
            process_id,
            root,
            raw,
        })
    }

    pub fn page(&self) -> CatalogManifestPage<'_> {
        CatalogManifestPage {
            process_id: self.process_id,
            root: self.root,
            offset: self.raw.offset,
            bytes: &self.raw.entries,
            last: self.raw.last,
        }
    }

    pub fn into_proto(self) -> wire::FetchCatalogManifestPageResponse {
        self.raw
    }
}

fn response_capacity(detail: &'static str) -> ProtocolError {
    ProtocolError::new(
        FieldPath::root(RESPONSE),
        ProtocolErrorKind::Capacity,
        detail,
    )
}

/// Protobuf length of a bytes field with a known payload length. The generated
/// envelope prices its own other fields, including the offset and last flag.
fn payload_wire_bytes(length: usize) -> Option<usize> {
    if length == 0 {
        return Some(0);
    }
    length.checked_add(
        prost::encoding::key_len(ENTRIES_TAG) + prost::encoding::encoded_len_varint(length as u64),
    )
}

fn fits(envelope: usize, payload: usize, limit: usize) -> bool {
    payload_wire_bytes(payload)
        .and_then(|size| envelope.checked_add(size))
        .is_some_and(|size| size <= limit)
}

fn largest_payload(available: usize, maximum: usize) -> usize {
    let mut low = 0;
    let mut high = maximum.min(available);
    while low < high {
        let candidate = low + (high - low).div_ceil(2);
        if payload_wire_bytes(candidate).is_some_and(|size| size <= available) {
            low = candidate;
        } else {
            high = candidate - 1;
        }
    }
    low
}

#[cfg(test)]
mod tests;
