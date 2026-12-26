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

//! Iceberg's selected cleanup capability and original source factory.

use std::sync::Arc;

use novarocks_connector_api::connector::ConnectorCleanupMaintenance;
use novarocks_connector_types::{
    CatalogConnectorBinding, ConnectorError, ConnectorErrorKind, LocalConnectorBindingKey,
};

pub use super::orphan_files::validate_mv_storage_locations;
use crate::metadata_context::IcebergMetadataContext;

#[derive(Clone)]
pub struct IcebergCleanupMaintenanceAdapter {
    key: LocalConnectorBindingKey,
    descriptor: CatalogConnectorBinding,
    runtime: Arc<IcebergMetadataContext>,
}

impl IcebergCleanupMaintenanceAdapter {
    pub fn new(
        key: LocalConnectorBindingKey,
        runtime: Arc<IcebergMetadataContext>,
    ) -> Result<Self, ConnectorError> {
        Ok(Self {
            descriptor: CatalogConnectorBinding {
                connector_name: novarocks_connector_types::ConnectorName::parse("iceberg")?,
                catalog_name: key.catalog_name.clone(),
            },
            key,
            runtime,
        })
    }
}

#[path = "cleanup_maintenance/async_original.rs"]
pub(crate) mod async_original;
impl ConnectorCleanupMaintenance for IcebergCleanupMaintenanceAdapter {
    fn metadata_cpu_source_type_id(&self) -> Result<std::any::TypeId, ConnectorError> {
        Ok(std::any::TypeId::of::<
            super::statistics::scoped_cpu::IcebergMetadataCpuOriginal,
        >())
    }

    fn begin_async_in(
        &self,
        start: &mut Option<novarocks_connector_api::connector::ConnectorCleanupAsyncStart>,
        metadata: Arc<dyn novarocks_connector_api::connector::ConnectorMetadata>,
        cpu: Arc<dyn novarocks_connector_api::connector::ConnectorMetadataCpuPort>,
        target: &mut Option<novarocks_connector_api::connector::ConnectorCleanupAsyncExecution>,
    ) -> Result<(), ConnectorError> {
        async_original::install_in(self, start, metadata, cpu, target)
    }
    fn initial_dependencies(
        &self,
    ) -> Result<Vec<novarocks_resource_api::SharedDependency>, ConnectorError> {
        self.runtime.metadata_action_initial_dependencies()
    }

    fn descriptor(&self) -> &CatalogConnectorBinding {
        &self.descriptor
    }

    fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.key
    }
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}

fn internal(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::Internal, message)
}
