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

//! A binding is narrower than its public catalog version. Reinstalling a catalog
//! can select another endpoint or principal without changing the public template.

use novarocks_connector_types::{CatalogHandle, StorageAccessDomainId};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// Created once by the owner of a materialized catalog. Clones keep exactly
/// that binding alive, without retaining its operator, request or credentials.
#[derive(Clone, Debug)]
pub struct MemoryScope(Arc<CatalogHandle>);

impl PartialEq for MemoryScope {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for MemoryScope {}

impl Hash for MemoryScope {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::ptr::hash(Arc::as_ptr(&self.0), state);
    }
}

impl MemoryScope {
    pub fn new(catalog: CatalogHandle) -> Self {
        Self(Arc::new(catalog))
    }

    /// The connector must establish an immutable reference and authorize this
    /// particular location before looking up a key. A path alone cannot do so.
    pub fn key(&self, domain: StorageAccessDomainId, location: &str) -> MetadataKey {
        MetadataKey {
            scope: self.clone(),
            domain,
            location: location.into(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct MetadataKey {
    scope: MemoryScope,
    domain: StorageAccessDomainId,
    location: Arc<str>,
}

impl MetadataKey {
    pub fn catalog(&self) -> &str {
        self.scope.0.catalog_name().as_str()
    }
    pub fn location(&self) -> &str {
        &self.location
    }
    pub fn weight(&self) -> u64 {
        (size_of::<Self>() + self.location.len() + self.catalog().len()) as u64
    }
}
