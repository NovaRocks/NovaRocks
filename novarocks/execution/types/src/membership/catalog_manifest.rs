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

use std::{fmt, mem};

use novarocks_cluster_types::WorkerProcessId;
use novarocks_connector_contract::{
    CATALOG_VERSION_BYTES, CatalogHandle, CatalogVersion, ConnectorInstanceId,
};
use sha2::{Digest, Sha256};

const MANIFEST_DOMAIN: &[u8] = b"novarocks.catalog-manifest.v1\0";
const NAME_LENGTH_BYTES: usize = mem::size_of::<u64>();

pub const CATALOG_MANIFEST_ROOT_BYTES: usize = 32;

/// SHA-256 of the versioned domain and the canonical stream of entries.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct CatalogManifestRoot([u8; CATALOG_MANIFEST_ROOT_BYTES]);

impl CatalogManifestRoot {
    pub const fn from_bytes(bytes: [u8; CATALOG_MANIFEST_ROOT_BYTES]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; CATALOG_MANIFEST_ROOT_BYTES] {
        &self.0
    }
}

/// Immutable deployment facts advertised by a backend process.
///
/// The format concatenates entries in ascending exact-name order. Each entry
/// is a big-endian u64 name length, the UTF-8 name, and its 32-byte version.
/// The empty manifest has no entries and is returned in one empty final page.
pub struct CatalogManifest {
    root: CatalogManifestRoot,
    bytes: Vec<u8>,
}

impl CatalogManifest {
    pub fn try_from_handles(
        handles: impl IntoIterator<Item = CatalogHandle>,
    ) -> Result<Self, CatalogManifestError> {
        let mut handles: Vec<_> = handles.into_iter().collect();
        handles.sort_unstable_by(|a, b| a.catalog_name().cmp(b.catalog_name()));
        if handles
            .windows(2)
            .any(|pair| pair[0].catalog_name() == pair[1].catalog_name())
        {
            return Err(CatalogManifestError::NonIncreasingNames);
        }
        let mut bytes = Vec::new();
        for handle in handles {
            let name = handle.catalog_name().as_str().as_bytes();
            bytes.extend_from_slice(&(name.len() as u64).to_be_bytes());
            bytes.extend_from_slice(name);
            bytes.extend_from_slice(handle.version().as_bytes());
        }
        let mut digest = Sha256::new_with_prefix(MANIFEST_DOMAIN);
        digest.update(&bytes);
        Ok(Self {
            root: CatalogManifestRoot(digest.finalize().into()),
            bytes,
        })
    }

    pub const fn root(&self) -> CatalogManifestRoot {
        self.root
    }

    /// Slice the canonical byte stream. The transport supplies the payload
    /// budget after admitting the requested response envelope.
    pub fn page(
        &self,
        process_id: WorkerProcessId,
        offset: u64,
        maximum_payload_bytes: usize,
    ) -> Result<CatalogManifestPage<'_>, CatalogManifestError> {
        let start = usize::try_from(offset).map_err(|_| CatalogManifestError::UnexpectedOffset)?;
        if start > self.bytes.len() || (!self.bytes.is_empty() && start == self.bytes.len()) {
            return Err(CatalogManifestError::UnexpectedOffset);
        }
        let remaining = &self.bytes[start..];
        let length = remaining.len().min(maximum_payload_bytes);
        if length == 0 && !remaining.is_empty() {
            return Err(CatalogManifestError::EmptyPage);
        }
        Ok(CatalogManifestPage {
            process_id,
            root: self.root,
            offset,
            bytes: &remaining[..length],
            last: length == remaining.len(),
        })
    }
}

impl fmt::Debug for CatalogManifest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CatalogManifest")
            .field("root", &self.root)
            .field("encoded_length", &self.bytes.len())
            .finish()
    }
}

/// One page projected from the authenticated backend transport.
#[derive(Clone, Copy)]
pub struct CatalogManifestPage<'a> {
    pub process_id: WorkerProcessId,
    pub root: CatalogManifestRoot,
    pub offset: u64,
    pub bytes: &'a [u8],
    pub last: bool,
}

/// The receiver owns only parsed facts and any one incomplete entry.
/// Accepting an invalid page consumes the reader and discards those facts.
pub struct CatalogManifestReader {
    process_id: WorkerProcessId,
    expected_root: CatalogManifestRoot,
    next_offset: u64,
    digest: Sha256,
    partial_entry: Vec<u8>,
    handles: Vec<CatalogHandle>,
}

pub enum CatalogManifestProgress {
    NeedPage(CatalogManifestReader),
    Verified(VerifiedCatalogManifest),
}

impl CatalogManifestReader {
    pub fn new(process_id: WorkerProcessId, expected_root: CatalogManifestRoot) -> Self {
        Self {
            process_id,
            expected_root,
            next_offset: 0,
            digest: Sha256::new_with_prefix(MANIFEST_DOMAIN),
            partial_entry: Vec::new(),
            handles: Vec::new(),
        }
    }

    pub const fn next_offset(&self) -> u64 {
        self.next_offset
    }

    pub fn accept_page(
        mut self,
        page: CatalogManifestPage<'_>,
    ) -> Result<CatalogManifestProgress, CatalogManifestError> {
        if page.process_id != self.process_id {
            return Err(CatalogManifestError::UnexpectedProcess);
        }
        if page.root != self.expected_root {
            return Err(CatalogManifestError::UnexpectedRoot);
        }
        if page.offset != self.next_offset {
            return Err(CatalogManifestError::UnexpectedOffset);
        }
        if page.bytes.is_empty() && (!page.last || page.offset != 0) {
            return Err(CatalogManifestError::EmptyPage);
        }
        self.next_offset = self
            .next_offset
            .checked_add(page.bytes.len() as u64)
            .ok_or(CatalogManifestError::UnexpectedOffset)?;
        self.append_entries(page.bytes)?;
        self.digest.update(page.bytes);
        if !page.last {
            return Ok(CatalogManifestProgress::NeedPage(self));
        }
        if !self.partial_entry.is_empty() {
            return Err(CatalogManifestError::TruncatedEntry);
        }
        if CatalogManifestRoot(self.digest.finalize().into()) != self.expected_root {
            return Err(CatalogManifestError::DigestMismatch);
        }
        Ok(CatalogManifestProgress::Verified(VerifiedCatalogManifest {
            process_id: self.process_id,
            root: self.expected_root,
            handles: self.handles,
        }))
    }

    fn append_entries(&mut self, mut bytes: &[u8]) -> Result<(), CatalogManifestError> {
        while !bytes.is_empty() {
            if self.partial_entry.is_empty()
                && let Some(length) = entry_length(bytes)?
                && length <= bytes.len()
            {
                let (entry, rest) = bytes.split_at(length);
                self.append_handle(entry)?;
                bytes = rest;
                continue;
            }
            if self.partial_entry.len() < NAME_LENGTH_BYTES {
                let count = (NAME_LENGTH_BYTES - self.partial_entry.len()).min(bytes.len());
                let (prefix, rest) = bytes.split_at(count);
                self.partial_entry.extend_from_slice(prefix);
                bytes = rest;
            }
            let Some(length) = entry_length(&self.partial_entry)? else {
                break;
            };
            let count = (length - self.partial_entry.len()).min(bytes.len());
            let (entry, rest) = bytes.split_at(count);
            self.partial_entry.extend_from_slice(entry);
            bytes = rest;
            if self.partial_entry.len() == length {
                let entry = mem::take(&mut self.partial_entry);
                self.append_handle(&entry)?;
            }
        }
        Ok(())
    }

    fn append_handle(&mut self, entry: &[u8]) -> Result<(), CatalogManifestError> {
        let version_start = entry.len() - CATALOG_VERSION_BYTES;
        let name = std::str::from_utf8(&entry[NAME_LENGTH_BYTES..version_start])
            .map_err(|_| CatalogManifestError::InvalidName)?;
        let name = ConnectorInstanceId::try_from_canonical(name)
            .map_err(|_| CatalogManifestError::InvalidName)?;
        if self
            .handles
            .last()
            .is_some_and(|previous| previous.catalog_name() >= &name)
        {
            return Err(CatalogManifestError::NonIncreasingNames);
        }
        let version = entry[version_start..]
            .try_into()
            .expect("complete catalog manifest entry has a fixed-width version");
        self.handles.push(CatalogHandle::new(
            name,
            CatalogVersion::from_bytes(version),
        ));
        Ok(())
    }
}

fn entry_length(bytes: &[u8]) -> Result<Option<usize>, CatalogManifestError> {
    let Some(prefix) = bytes.first_chunk::<NAME_LENGTH_BYTES>() else {
        return Ok(None);
    };
    let name_length = usize::try_from(u64::from_be_bytes(*prefix))
        .map_err(|_| CatalogManifestError::InvalidEntryLength)?;
    if name_length == 0 {
        return Err(CatalogManifestError::InvalidName);
    }
    let length = name_length
        .checked_add(NAME_LENGTH_BYTES + CATALOG_VERSION_BYTES)
        .ok_or(CatalogManifestError::InvalidEntryLength)?;
    Ok(Some(length))
}

/// Complete, validated remote facts usable by the backend topology owner.
#[derive(Debug, Eq, PartialEq)]
pub struct VerifiedCatalogManifest {
    process_id: WorkerProcessId,
    root: CatalogManifestRoot,
    handles: Vec<CatalogHandle>,
}

impl VerifiedCatalogManifest {
    pub const fn process_id(&self) -> WorkerProcessId {
        self.process_id
    }

    pub const fn root(&self) -> CatalogManifestRoot {
        self.root
    }

    pub fn handles(&self) -> &[CatalogHandle] {
        &self.handles
    }

    pub fn contains(&self, handle: &CatalogHandle) -> bool {
        self.handles.binary_search(handle).is_ok()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogManifestError {
    UnexpectedProcess,
    UnexpectedRoot,
    UnexpectedOffset,
    EmptyPage,
    InvalidEntryLength,
    InvalidName,
    NonIncreasingNames,
    TruncatedEntry,
    DigestMismatch,
}

impl fmt::Display for CatalogManifestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::UnexpectedProcess => "catalog manifest page belongs to a different process",
            Self::UnexpectedRoot => "catalog manifest page has a different root",
            Self::UnexpectedOffset => "catalog manifest page has an unexpected byte offset",
            Self::EmptyPage => "catalog manifest page cannot advance with an empty payload",
            Self::InvalidEntryLength => "catalog manifest entry length is not representable",
            Self::InvalidName => "catalog manifest entry has an invalid canonical name",
            Self::NonIncreasingNames => "catalog manifest names must be distinct and sorted",
            Self::TruncatedEntry => "catalog manifest ends inside an entry",
            Self::DigestMismatch => "catalog manifest bytes do not match the advertised root",
        })
    }
}

impl std::error::Error for CatalogManifestError {}

#[cfg(test)]
mod tests;
