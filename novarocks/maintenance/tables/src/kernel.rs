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

use crate::execution::TableMaintenanceService;
use novarocks_catalog::{
    CatalogApplicationPort, ConnectorControlHost, resolver::ResolvedTableTarget,
};
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorControlRegistry, ConnectorMetadataCpuPort,
    ConnectorRequestContext,
};
use novarocks_connector_types::{ConnectorError, ConnectorTableObjectId};
use novarocks_query::session_error::QueryServiceError;
use std::sync::Arc;
#[async_trait::async_trait]
pub trait MaintenanceProtection: Send + Sync {
    async fn check(
        &self,
        pin: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        context: ConnectorRequestContext,
    ) -> Result<(), QueryServiceError>;
    async fn guarded_object(
        &self,
        pin: &ConnectorControlPlanningPin,
        target: &ResolvedTableTarget,
        context: ConnectorRequestContext,
        cpu: Arc<dyn ConnectorMetadataCpuPort>,
    ) -> Result<Option<ConnectorTableObjectId>, QueryServiceError>;
    fn connector_error(&self, error: ConnectorError) -> QueryServiceError;
}
impl novarocks_catalog::resolver::CatalogAdmission for MaintenanceExecutionKernel {
    fn catalog_application(&self) -> Option<&dyn CatalogApplicationPort> {
        self.catalog_application().map(Arc::as_ref)
    }
}
/// Table-maintenance command dependencies.
#[derive(Clone)]
pub struct MaintenanceExecutionKernel {
    rewrite_runtime: Option<MaintenanceRewriteRuntime>,
    catalog_application: Option<Arc<dyn CatalogApplicationPort>>,
    connector_control: Arc<dyn ConnectorControlRegistry>,
    connector_control_host: Arc<ConnectorControlHost>,
    protection: Arc<dyn MaintenanceProtection>,
    service: Arc<dyn TableMaintenanceService>,
}

/// The exact existing host leaves used by one maintenance Action. This owns
/// neither a new Root nor a runtime, and exposes no caller-selected CPU work.
#[derive(Clone)]
pub struct MaintenanceRewriteRuntime {
    pub blocking: novarocks_query::blocking_io::ConnectorBlockingIoSupervisor,
    pub writers: Arc<dyn crate::execution::rewrite_port::RewriteFactory>,
}

impl MaintenanceExecutionKernel {
    pub fn new(
        catalog_application: Option<Arc<dyn CatalogApplicationPort>>,
        connector_control: Arc<dyn ConnectorControlRegistry>,
        connector_control_host: Arc<ConnectorControlHost>,
        protection: Arc<dyn MaintenanceProtection>,
        service: Arc<dyn TableMaintenanceService>,
    ) -> Self {
        Self {
            rewrite_runtime: None,
            catalog_application,
            connector_control,
            connector_control_host,
            protection,
            service,
        }
    }

    pub fn with_rewrite_runtime(mut self, original: MaintenanceRewriteRuntime) -> Self {
        self.rewrite_runtime = Some(original);
        self
    }
    pub fn rewrite_runtime(
        &self,
    ) -> Result<&MaintenanceRewriteRuntime, novarocks_query::statement_error::StatementError> {
        self.rewrite_runtime
            .as_ref()
            .ok_or(novarocks_query::statement_error::StatementError::NotReady)
    }

    /// The connector controls a maintenance-owned read may resolve.
    pub fn connector_control_host(&self) -> &Arc<ConnectorControlHost> {
        &self.connector_control_host
    }

    pub fn catalog_application(&self) -> Option<&Arc<dyn CatalogApplicationPort>> {
        self.catalog_application.as_ref()
    }

    pub fn connector_control(&self) -> &Arc<dyn ConnectorControlRegistry> {
        &self.connector_control
    }

    pub fn protection(&self) -> &Arc<dyn MaintenanceProtection> {
        &self.protection
    }

    pub fn service(&self) -> &Arc<dyn TableMaintenanceService> {
        &self.service
    }
}
