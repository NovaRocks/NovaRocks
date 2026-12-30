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

//! Explicit process-local resources used by connector filesystem bindings.
//!
//! A composition root supplies all asynchronous and credential-bearing state.
//! This crate never discovers a Tokio runtime or creates a process-global
//! fallback on behalf of a connector.

use std::sync::Arc;

use crate::{
    FileIoRuntime, FileIoSpawner, FsAccessResolver, ObjectStoreProviderPool, RefreshExecutor,
    RefreshPolicy, StorageAuthorityRegistry,
};

/// Filesystem resources bound by a catalog or execution binding.
///
/// Endpoint configuration and secret material are intentionally absent. Each
/// acquire operation supplies those short-lived values explicitly while this
/// resource owns only shared, bounded, process-lived state: the object-store
/// provider pool and the storage authority registry.
///
/// Those two belong together. The pool key now names an authority rather than
/// a query-scoped lease, so a resident operator signs with whatever authority
/// it captured at construction. If each resolution minted its own authority,
/// material installed by a later resolution would never reach that operator and
/// it would stop working the moment its first material expired. The registry is
/// what makes the two agree, which is why it is composed alongside the pool
/// rather than left to each caller (CAD-1 D0 and D10 together).
#[derive(Clone)]
pub struct FsAccessResources {
    object_store_provider_pool: Arc<ObjectStoreProviderPool>,
    storage_authority_registry: Arc<StorageAuthorityRegistry>,
    access_resolver: FsAccessResolver,
    memory: Option<Arc<crate::file_system_cache::MemoryStore>>,
    disk: Option<Arc<crate::file_system_cache::disk::DiskStore>>,
    file_runtime: Arc<dyn FileIoRuntime>,
    file_io_spawner: Arc<dyn FileIoSpawner>,
}

impl std::fmt::Debug for FsAccessResources {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FsAccessResources")
            .field(
                "object_store_provider_pool",
                &self.object_store_provider_pool,
            )
            .field(
                "storage_authority_registry",
                &self.storage_authority_registry,
            )
            .field("access_resolver", &self.access_resolver)
            .finish_non_exhaustive()
    }
}

impl FsAccessResources {
    /// Constructs a binding from composition-owned resources.
    ///
    /// All services are mandatory arguments so connectors cannot silently
    /// discover a current runtime, construct a fallback runtime, or use a
    /// process-global filesystem service.
    pub fn new(
        object_store_provider_pool: Arc<ObjectStoreProviderPool>,
        access_resolver: FsAccessResolver,
        file_runtime: Arc<dyn FileIoRuntime>,
        refresh_executor: Arc<dyn RefreshExecutor>,
        file_io_spawner: Arc<dyn FileIoSpawner>,
    ) -> Self {
        // The registry is exactly as shared as the pool beside it. Refreshes
        // belong to the credential service and never use the read spawner.
        let storage_authority_registry = Arc::new(StorageAuthorityRegistry::with_default_options(
            refresh_executor,
            RefreshPolicy::default(),
        ));
        Self {
            object_store_provider_pool,
            storage_authority_registry,
            memory: None,
            disk: None,
            access_resolver,
            file_runtime,
            file_io_spawner,
        }
    }

    /// Derive a file I/O view of the same process-local storage owner.
    ///
    /// Reads may use a dedicated I/O runtime while writes use the role runtime.
    /// Both views retain the same provider pool, authority registry and refresh
    /// executor and resolver, including the worker's optional file cache.
    pub fn with_file_io(
        &self,
        file_runtime: Arc<dyn FileIoRuntime>,
        file_io_spawner: Arc<dyn FileIoSpawner>,
    ) -> Self {
        Self {
            object_store_provider_pool: Arc::clone(&self.object_store_provider_pool),
            storage_authority_registry: Arc::clone(&self.storage_authority_registry),
            access_resolver: self.access_resolver.clone(),
            memory: self.memory.clone(),
            disk: self.disk.clone(),
            file_runtime,
            file_io_spawner,
        }
    }

    pub fn with_memory_store(mut self, store: Arc<crate::file_system_cache::MemoryStore>) -> Self {
        self.memory = Some(store);
        self
    }

    pub fn with_disk_store(
        mut self,
        store: Arc<crate::file_system_cache::disk::DiskStore>,
    ) -> Self {
        self.disk = Some(store);
        self
    }
    pub fn disk_store(&self) -> Option<&Arc<crate::file_system_cache::disk::DiskStore>> {
        self.disk.as_ref()
    }

    pub fn memory_store(&self) -> Option<&Arc<crate::file_system_cache::MemoryStore>> {
        self.memory.as_ref()
    }

    pub fn object_store_provider_pool(&self) -> &Arc<ObjectStoreProviderPool> {
        &self.object_store_provider_pool
    }

    /// The process-lived home of storage authorities. A binding must look its
    /// authority up here rather than minting one per resolution: the operator
    /// pool keys on the authority identity, so two authorities with the same
    /// identity would leave the resident operator holding the stale one.
    pub fn storage_authority_registry(&self) -> &Arc<StorageAuthorityRegistry> {
        &self.storage_authority_registry
    }

    pub fn access_resolver(&self) -> FsAccessResolver {
        self.access_resolver.clone()
    }

    pub fn file_runtime(&self) -> &Arc<dyn FileIoRuntime> {
        &self.file_runtime
    }

    pub fn file_io_spawner(&self) -> &Arc<dyn FileIoSpawner> {
        &self.file_io_spawner
    }
}

#[cfg(test)]
mod tests;
