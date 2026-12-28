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

use crate::{planning::WriteSource, protection::WriteProtection};
use novarocks_catalog::{
    CatalogApplicationPort, ConnectorControlHost,
    query_catalog::{CatalogServiceSource, QueryCatalogService},
};
use novarocks_connector_api::connector::ConnectorControlRegistry;
use novarocks_query::{
    blocking_io::ConnectorBlockingIoSupervisor,
    cpu::DispatchExecutor,
    preparation::{
        package_freeze::CompiledPackageCarrier, unified_statistics::UnifiedStatisticsResolver,
    },
};
use std::sync::Arc;
impl CatalogServiceSource for DmlExecutionKernel {
    fn catalog_service(&self) -> &Arc<QueryCatalogService> {
        self.catalog_service()
    }
}
/// Foreground and historical DML execution dependencies, including CTAS.
///
/// The CTAS recovery adapter must use this same connector-control generation;
/// it is not a separate recovery context or scheduler.
#[derive(Clone)]
pub struct DmlExecutionKernel {
    functions: Arc<novarocks_functions::EngineFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_functions::ConstantValidation,
    static_plan_carrier: CompiledPackageCarrier,
    catalog_service: Arc<QueryCatalogService>,
    catalog_application: Option<Arc<dyn CatalogApplicationPort>>,
    connector_control: Arc<dyn ConnectorControlRegistry>,
    connector_control_host: Arc<ConnectorControlHost>,
    unified_statistics: Arc<UnifiedStatisticsResolver>,
    source: Arc<dyn Fn() -> Arc<WriteSource> + Send + Sync>,
    protection: Arc<dyn WriteProtection>,
    dispatch_executor: Option<DispatchExecutor>,
    write_runtime: Option<ConnectorBlockingIoSupervisor>,
}
#[derive(Clone)]
pub struct DmlPlanningServices {
    functions: Arc<novarocks_functions::EngineFunctionCatalog>,
    sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    constant_policy: novarocks_functions::ConstantValidation,
    static_plan_carrier: CompiledPackageCarrier,
    catalog_service: Arc<QueryCatalogService>,
}

impl DmlPlanningServices {
    pub fn new(
        functions: Arc<novarocks_functions::EngineFunctionCatalog>,
        catalog_service: Arc<QueryCatalogService>,
        constant_policy: novarocks_functions::ConstantValidation,
        static_plan_carrier: CompiledPackageCarrier,
        sealed_functions: Arc<novarocks_functions::PureEngineFunctionCatalog>,
    ) -> Self {
        Self {
            functions,
            sealed_functions,
            constant_policy,
            static_plan_carrier,
            catalog_service,
        }
    }
}

impl DmlExecutionKernel {
    pub fn new(
        planning: DmlPlanningServices,
        catalog_application: Option<Arc<dyn CatalogApplicationPort>>,
        connector_control: Arc<dyn ConnectorControlRegistry>,
        connector_control_host: Arc<ConnectorControlHost>,
        unified_statistics: Arc<UnifiedStatisticsResolver>,
        source: Arc<dyn Fn() -> Arc<WriteSource> + Send + Sync>,
        protection: Arc<dyn WriteProtection>,
    ) -> Self {
        let DmlPlanningServices {
            functions,
            sealed_functions,
            constant_policy,
            static_plan_carrier,
            catalog_service,
        } = planning;
        Self {
            functions,
            sealed_functions,
            constant_policy,
            static_plan_carrier,
            catalog_service,
            catalog_application,
            connector_control,
            connector_control_host,
            unified_statistics,
            source,
            protection,
            dispatch_executor: None,
            write_runtime: None,
        }
    }

    /// Original role-owned handles, installed before any INSERT action.
    pub fn with_write_runtime(
        mut self,
        blocking: ConnectorBlockingIoSupervisor,
        dispatcher: DispatchExecutor,
    ) -> Self {
        self.write_runtime = Some(blocking);
        self.dispatch_executor = Some(dispatcher);
        self
    }
    pub fn source(&self) -> Arc<WriteSource> {
        (self.source)()
    }
    pub fn protection(&self) -> &dyn WriteProtection {
        self.protection.as_ref()
    }
    pub fn write_runtime(&self) -> Result<&ConnectorBlockingIoSupervisor, String> {
        self.write_runtime
            .as_ref()
            .ok_or_else(|| "INSERT original execution handles are not installed".to_owned())
    }
    pub fn dispatch_executor(&self) -> Result<&novarocks_query::cpu::DispatchExecutor, String> {
        self.dispatch_executor
            .as_ref()
            .ok_or_else(|| "DML statement dispatcher is not installed".to_owned())
    }

    pub fn connector_request_context_for_execution(
        &self,
        query_options: Option<&novarocks_execution_types::query_options::QueryOptions>,
        execution: &novarocks_query::admitted_query_context::QueryExecutionContext,
    ) -> Result<novarocks_connector_api::connector::ConnectorRequestContext, String> {
        novarocks_query::preparation::request::connector_request_context_for_execution(
            query_options,
            execution,
        )
    }

    pub const fn constant_policy(&self) -> novarocks_functions::ConstantValidation {
        self.constant_policy
    }

    pub fn function_catalog(&self) -> &Arc<novarocks_functions::EngineFunctionCatalog> {
        &self.functions
    }

    pub fn sealed_functions(&self) -> &Arc<novarocks_functions::PureEngineFunctionCatalog> {
        &self.sealed_functions
    }

    /// The static carrier this kernel freezes completed plans into.
    pub const fn static_plan_carrier(&self) -> &CompiledPackageCarrier {
        &self.static_plan_carrier
    }

    /// The connector controls this statement may resolve.
    pub fn connector_control_host(&self) -> &Arc<ConnectorControlHost> {
        &self.connector_control_host
    }

    pub fn catalog_service(&self) -> &Arc<QueryCatalogService> {
        &self.catalog_service
    }

    pub fn catalog_application(&self) -> Option<&Arc<dyn CatalogApplicationPort>> {
        self.catalog_application.as_ref()
    }

    pub fn connector_control(&self) -> &Arc<dyn ConnectorControlRegistry> {
        &self.connector_control
    }

    pub fn unified_statistics(&self) -> &Arc<UnifiedStatisticsResolver> {
        &self.unified_statistics
    }
}

impl novarocks_catalog::resolver::CatalogAdmission for DmlExecutionKernel {
    fn catalog_application(&self) -> Option<&dyn CatalogApplicationPort> {
        self.catalog_application().map(Arc::as_ref)
    }
}
