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

//! Role-local S3 installation. Only the public catalog handle crosses the wire.
pub use crate::file_io::ManagedIo;
use crate::file_io::Warehouse;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{
    CatalogHandle, ConnectorError, ConnectorErrorKind, StorageAccessDomainId,
};
use novarocks_fs::{
    FileCancellation, FileError, FileRangeBinding, FileRangeService, FileResult, FsAccessHandle,
    FsAccessResources, ObjectStoreAccessContext, ObjectStoreEndpointConfig, ObjectStoreProtocol,
    ObjectStoreSecretMaterial, SecretValue, StaticObjectStoreIdentity,
    file_system_cache::disk::DiskScope,
};
use sha2::{Digest, Sha256};
use std::sync::Arc;

/// An exact warehouse and its role-local static signing credentials.
pub struct Storage {
    warehouse: Warehouse,
    endpoint: ObjectStoreEndpointConfig,
    secrets: ObjectStoreSecretMaterial,
    hms: Option<Arc<dyn crate::hms::discovery::Directory>>,
    cache: bool,
}

impl Storage {
    #[cfg(test)]
    pub(crate) fn with_directory(
        mut self,
        directory: Arc<dyn crate::hms::discovery::Directory>,
    ) -> Self {
        self.hms = Some(directory);
        self
    }
    pub fn with_metastore(mut self, catalog: crate::hms::config::Discovery) -> Self {
        self.hms = Some(Arc::new(catalog));
        self
    }
    pub fn new(
        warehouse: &str,
        endpoint: &str,
        region: &str,
        path_style: bool,
        key: SecretValue,
        secret: SecretValue,
        cache: bool,
    ) -> FileResult<Self> {
        if region.trim().is_empty() || key.is_empty() || secret.is_empty() {
            return Err(FileError::invalid(
                "missing Paimon S3 region or local credentials",
            ));
        }
        Ok(Self {
            warehouse: Warehouse::parse(warehouse)?,
            hms: None,
            endpoint: ObjectStoreEndpointConfig {
                endpoint: novarocks_fs::normalize_s3_endpoint(endpoint)?,
                protocol: ObjectStoreProtocol::S3,
                enable_path_style_access: Some(path_style),
                region: Some(region.to_owned()),
                retry_max_times: None,
                retry_min_delay_ms: None,
                retry_max_delay_ms: None,
                timeout_ms: None,
                io_timeout_ms: None,
            },
            secrets: ObjectStoreSecretMaterial {
                access_key_id: key,
                access_key_secret: secret,
                session_token: None,
            },
            cache,
        })
    }

    pub fn warehouse(&self) -> &str {
        self.warehouse.uri()
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint.endpoint
    }
}

pub struct Installation {
    handle: CatalogHandle,
    domain: StorageAccessDomainId,
    storage: Arc<Storage>,
    identity: StaticObjectStoreIdentity,
    resources: FsAccessResources,
    disk: Option<DiskScope>,
    ranges: Option<Arc<FileRangeService>>,
}

impl Installation {
    pub(crate) fn metastore(&self) -> Option<&Arc<dyn crate::hms::discovery::Directory>> {
        self.storage.hms.as_ref()
    }
    pub(crate) fn dependency(
        &self,
    ) -> Result<novarocks_resource_api::SharedDependency, ConnectorError> {
        Ok(self
            .resources
            .access_resolver()
            .selected_dependency(self.storage.warehouse(), Some(&self.storage.endpoint))?)
    }

    pub(crate) fn new(
        handle: &CatalogHandle,
        storage: Arc<Storage>,
        resources: FsAccessResources,
        ranges: Option<Arc<FileRangeService>>,
    ) -> Result<Self, ConnectorError> {
        if storage.cache && resources.disk_store().is_none() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "Paimon disk cache requires an alluxio manager",
            ));
        }
        let mut hash = Sha256::new();
        hash.update(b"novarocks.paimon.s3.v1");
        hash.update(handle.catalog_name().as_str());
        hash.update(handle.version().as_bytes());
        hash.update([u8::from(ranges.is_some())]);
        Ok(Self {
            handle: handle.clone(),
            domain: StorageAccessDomainId::from_bytes(hash.finalize().into()),
            disk: storage.cache.then(|| DiskScope::installed(handle)),
            identity: StaticObjectStoreIdentity::new(storage.secrets.clone()),
            storage,
            resources,
            ranges,
        })
    }

    pub(crate) fn handle(&self) -> &CatalogHandle {
        &self.handle
    }

    pub(crate) fn warehouse(&self) -> &Warehouse {
        &self.storage.warehouse
    }

    pub(crate) async fn resolve(
        &self,
        location: &str,
        request: &ConnectorRequestContext,
        stop: &FileCancellation,
    ) -> FileResult<FsAccessHandle> {
        self.warehouse().relative(location)?;
        stop.check()?;
        let credentials = ObjectStoreAccessContext::for_deployment_static(
            self.storage.endpoint.clone(),
            self.handle.clone(),
            self.identity.clone(),
            self.resources.object_store_provider_pool(),
        );
        if self.disk.is_some() {
            credentials.authorize_cache(Some(request), stop).await?;
        }
        let resolver = self.resources.access_resolver();
        let access = resolver
            .resolve_locations_async(self.domain, [location], Some(credentials), stop)
            .await?
            .with_request_context(request.clone());
        stop.check()?;
        Ok(
            if let (Some(scope), Some(store)) = (&self.disk, self.resources.disk_store()) {
                access.with_authorized_pages(store.bind(scope.clone(), None))
            } else {
                access
            },
        )
    }

    pub fn range_service(&self) -> Option<&Arc<FileRangeService>> {
        self.ranges.as_ref()
    }

    pub fn open(
        self: &Arc<Self>,
        request: ConnectorRequestContext,
        ranges: Option<FileRangeBinding>,
    ) -> Result<ManagedIo, ConnectorError> {
        match (&self.ranges, &ranges) {
            (None, None) => {}
            (Some(service), Some(binding)) if Arc::ptr_eq(service, binding.service()) => {}
            _ => {
                return Err(ConnectorError::new(
                    ConnectorErrorKind::PermissionDenied,
                    "Paimon I/O requires the installed role's scan service",
                ));
            }
        }
        let stop = FileCancellation::from_connector_request(&request);
        ManagedIo::new(self.clone(), request, ranges, stop)
    }
}
