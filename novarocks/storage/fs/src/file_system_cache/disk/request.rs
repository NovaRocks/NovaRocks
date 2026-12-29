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


use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;

use novarocks_connector_types::{CatalogHandle, StorageAccessDomainId};
use sha2::{Digest, Sha256};

use crate::{BoundFile, FileIdentity};

/// A scope belongs to one materialized access binding. Neither credentials
/// nor a hash of credentials may be supplied as an access identity.
#[derive(Clone, Debug)]
pub struct DiskScope {
    catalog: Arc<str>,
    digest: [u8; 32],
    persistent: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct DiskFileKey {
    digest: [u8; 32],
    persistent: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct PageKey {
    pub(super) digest: [u8; 32],
    pub(super) persistent: bool,
}

impl DiskScope {
    /// Use when the binding proves equivalence only within this installation.
    pub fn installed(catalog: &CatalogHandle) -> Self {
        let nonce = RandomState::new().hash_one(());
        Self::new(catalog, false, &nonce.to_le_bytes())
    }

    /// The connector attests that this public identity selects the same
    /// endpoint, purpose and access principal after restarting the role.
    pub fn stable(catalog: &CatalogHandle, public_identity: &[u8; 32]) -> Self {
        Self::new(catalog, true, public_identity)
    }

    fn new(catalog: &CatalogHandle, persistent: bool, identity: &[u8]) -> Self {
        let name = catalog.catalog_name().as_str();
        let mut hash = Sha256::new();
        hash.update(b"NovaRocks disk binding v1");
        hash.update([u8::from(persistent)]);
        hash.update(identity);
        hash.update(catalog.version().as_bytes());
        hash.update(name.as_bytes());
        Self {
            catalog: name.into(),
            digest: hash.finalize().into(),
            persistent,
        }
    }

    pub fn catalog(&self) -> &str {
        &self.catalog
    }

    /// Called only after the original resolver authorizes this exact input.
    /// Missing generation evidence bypasses lookup, expansion and publication.
    pub fn file(&self, file: &BoundFile, page_size: u64) -> Option<DiskFileKey> {
        let mut key = self.identify(file.access_domain(), file.identity(), page_size)?;
        // The connector may use a relative display path for the reader. The
        // resolved object's full location is part of the binding as well.
        let mut hash = Sha256::new();
        hash.update(key.digest);
        hash.update(file.location().original().as_bytes());
        key.digest = hash.finalize().into();
        Some(key)
    }

    pub(super) fn identify(
        &self,
        domain: StorageAccessDomainId,
        identity: &FileIdentity,
        page_size: u64,
    ) -> Option<DiskFileKey> {
        let generation = identity.generation()?;
        let mut hash = Sha256::new();
        hash.update(self.digest);
        hash.update(domain.as_bytes());
        hash.update(page_size.to_le_bytes());
        hash.update(identity.file_size().to_le_bytes());
        hash.update((identity.path().len() as u64).to_le_bytes());
        hash.update(identity.path().as_bytes());
        generation.update_digest(&mut hash);
        Some(DiskFileKey {
            digest: hash.finalize().into(),
            persistent: self.persistent,
        })
    }
}

impl DiskFileKey {
    pub fn page(&self, number: u64) -> PageKey {
        let mut hash = Sha256::new();
        hash.update(self.digest);
        hash.update(number.to_le_bytes());
        PageKey {
            digest: hash.finalize().into(),
            persistent: self.persistent,
        }
    }
}

/// The role converts per-filesystem percentage limits to bytes before opening
/// the store. Capacity need not hold an entire regular page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskDirectory {
    pub path: std::path::PathBuf,
    pub capacity: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiskConfig {
    pub directories: Vec<DiskDirectory>,
    pub page_size: u64,
    pub ttl: std::time::Duration,
}

impl DiskConfig {
    /// AlluxioConfigurationFactory rounds the supplied duration to seconds.
    /// Keep the original duration available for reporting and policy selection.
    pub fn effective_ttl(&self) -> std::time::Duration {
        let carry = u64::from(self.ttl.subsec_millis() >= 500);
        std::time::Duration::from_secs(self.ttl.as_secs().saturating_add(carry))
    }
}
