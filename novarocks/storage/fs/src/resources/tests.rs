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

//! Exercise role-owned resources without exposing their private registries.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use novarocks_connector_types::{
    CatalogHandle, CatalogName, CatalogVersion, StaticCredentialReference,
    StorageCredentialScopePrefix,
};

use super::*;
use crate::{
    AcquisitionFailure, AuthorityCapabilityPath, AuthorityMaterial, AuthorityMaterialSource,
    FileIoFuture, FileIoJob, FileResult, SecretValue, StorageAuthorityId, TokioFileIoRuntime,
    TokioFileIoSpawner,
};

struct CountingSpawner {
    inner: TokioFileIoSpawner,
    spawns: AtomicUsize,
}

impl FileIoSpawner for CountingSpawner {
    fn spawn(&self, task: FileIoFuture) -> FileResult<FileIoJob> {
        self.spawns.fetch_add(1, Ordering::Relaxed);
        self.inner.spawn(task)
    }
}

struct CountingRefreshExecutor {
    inner: crate::TokioRefreshExecutor,
    refreshes: AtomicUsize,
}

impl RefreshExecutor for CountingRefreshExecutor {
    fn execute(&self, job: Box<dyn FnOnce() + Send + 'static>) {
        self.refreshes.fetch_add(1, Ordering::Relaxed);
        self.inner.execute(job);
    }
}

struct CountingSource {
    acquisitions: AtomicUsize,
}

impl AuthorityMaterialSource for CountingSource {
    fn acquire(&self, _deadline: Instant) -> Result<AuthorityMaterial, AcquisitionFailure> {
        self.acquisitions.fetch_add(1, Ordering::Relaxed);
        Ok(AuthorityMaterial::new(
            SecretValue::new("access-key"),
            SecretValue::new("secret-key"),
            Some(SecretValue::new("session-token")),
            Instant::now() + Duration::from_secs(3600),
        ))
    }
}

#[test]
fn file_io_views_share_one_authority_and_its_original_refresh_executor() {
    let owner_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("owner runtime");
    let scan_runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .expect("scan runtime");
    let owner_io: Arc<dyn FileIoRuntime> =
        Arc::new(TokioFileIoRuntime::new(owner_runtime.handle().clone()));
    let scan_io: Arc<dyn FileIoRuntime> =
        Arc::new(TokioFileIoRuntime::new(scan_runtime.handle().clone()));
    let owner_spawner = Arc::new(CountingSpawner {
        inner: TokioFileIoSpawner::new(owner_runtime.handle().clone()),
        spawns: AtomicUsize::new(0),
    });
    let scan_spawner = Arc::new(CountingSpawner {
        inner: TokioFileIoSpawner::new(scan_runtime.handle().clone()),
        spawns: AtomicUsize::new(0),
    });
    let refresh_executor = Arc::new(CountingRefreshExecutor {
        inner: crate::TokioRefreshExecutor::new(owner_runtime.handle().clone()),
        refreshes: AtomicUsize::new(0),
    });
    let refresh: Arc<dyn RefreshExecutor> = refresh_executor.clone();
    let owner_tasks: Arc<dyn FileIoSpawner> = owner_spawner.clone();
    let scan_tasks: Arc<dyn FileIoSpawner> = scan_spawner.clone();
    let write = FsAccessResources::new(
        Arc::new(
            ObjectStoreProviderPool::new(crate::ObjectStoreProviderPoolOptions::default())
                .expect("provider pool"),
        ),
        FsAccessResolver::new(),
        Arc::clone(&owner_io),
        Arc::clone(&refresh),
        Arc::clone(&owner_tasks),
    );
    let store = Arc::new(crate::file_system_cache::MemoryStore::new(
        8192,
        2048,
        Duration::from_secs(300),
    ));
    let write = write.with_memory_store(store.clone());
    let read = write.with_file_io(Arc::clone(&scan_io), Arc::clone(&scan_tasks));
    assert!(Arc::ptr_eq(&store, read.memory_store().unwrap()));
    assert!(Arc::ptr_eq(write.file_runtime(), &owner_io));
    assert!(Arc::ptr_eq(read.file_runtime(), &scan_io));
    assert!(Arc::ptr_eq(write.file_io_spawner(), &owner_tasks));
    assert!(Arc::ptr_eq(read.file_io_spawner(), &scan_tasks));
    assert!(!Arc::ptr_eq(write.file_runtime(), read.file_runtime()));
    assert!(Arc::ptr_eq(
        write.object_store_provider_pool(),
        read.object_store_provider_pool()
    ));
    assert!(Arc::ptr_eq(
        write.storage_authority_registry(),
        read.storage_authority_registry()
    ));

    let id = StorageAuthorityId::new(
        CatalogHandle::new(
            CatalogName::parse("lake").expect("catalog name"),
            CatalogVersion::from_bytes([7; 32]),
        ),
        StorageCredentialScopePrefix::try_from_normalized("s3://warehouse/").expect("scope prefix"),
        AuthorityCapabilityPath::CredentialsEndpoint {
            table: novarocks_connector_api::connector::CredentialTableIdentity::try_new(
                vec![std::sync::Arc::from("sales")],
                std::sync::Arc::from("orders"),
                std::sync::Arc::from("8f1d0c6e-0000-4000-8000-000000000001"),
            )
            .unwrap(),
            principal: StaticCredentialReference::try_new("vending", "g1")
                .expect("vending principal"),
            routing: novarocks_connector_api::connector::CredentialRoutingContext::try_new(
                "https://catalog.example/credentials",
                [],
            )
            .expect("routing context"),
        },
    );
    let source = Arc::new(CountingSource {
        acquisitions: AtomicUsize::new(0),
    });
    let read_authority = read
        .storage_authority_registry()
        .authority(&id, Instant::now(), || (source.clone(), None));
    let write_authority = write
        .storage_authority_registry()
        .authority(&id, Instant::now(), || {
            panic!("the second I/O view must reuse the resident authority")
        });
    assert!(Arc::ptr_eq(&read_authority, &write_authority));
    let deadline = Instant::now() + Duration::from_secs(5);
    owner_runtime.block_on(async {
        read_authority
            .material_for_request(Instant::now(), deadline)
            .await
            .expect("first view acquires material");
        write_authority
            .material_for_request(Instant::now(), deadline)
            .await
            .expect("second view reuses material");
    });
    assert_eq!(source.acquisitions.load(Ordering::Relaxed), 1);
    assert_eq!(refresh_executor.refreshes.load(Ordering::Relaxed), 1);
    assert_eq!(owner_spawner.spawns.load(Ordering::Relaxed), 0);
    assert_eq!(scan_spawner.spawns.load(Ordering::Relaxed), 0);
    assert_eq!(write.storage_authority_registry().metrics().misses, 1);
    assert_eq!(write.storage_authority_registry().metrics().hits, 1);
    assert_eq!(read_authority.metrics().refreshes_applied, 1);
}

#[test]
fn retains_the_explicitly_composed_runtime_services() {
    let runtime = tokio::runtime::Runtime::new().expect("build explicit Tokio runtime");
    let file_runtime: Arc<dyn FileIoRuntime> =
        Arc::new(TokioFileIoRuntime::new(runtime.handle().clone()));
    let io_spawner: Arc<dyn FileIoSpawner> =
        Arc::new(TokioFileIoSpawner::new(runtime.handle().clone()));
    let resources = FsAccessResources::new(
        Arc::new(
            ObjectStoreProviderPool::new(crate::ObjectStoreProviderPoolOptions::default())
                .expect("provider pool"),
        ),
        FsAccessResolver::new(),
        Arc::clone(&file_runtime),
        crate::TokioRefreshExecutor::shared(runtime.handle().clone()),
        Arc::clone(&io_spawner),
    );

    assert!(Arc::ptr_eq(resources.file_runtime(), &file_runtime));
    assert!(Arc::ptr_eq(resources.file_io_spawner(), &io_spawner));
    assert_eq!(
        resources.object_store_provider_pool().options(),
        crate::ObjectStoreProviderPoolOptions::default()
    );
}
