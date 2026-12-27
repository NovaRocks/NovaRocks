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

use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_query::preparation::request::ungoverned_connector_deadline;
use novarocks_resource_api::stop::StopSource;
use std::sync::Arc;
pub fn connector_request_context(
    stop: novarocks_resource_api::stop::StopToken,
) -> Result<ConnectorRequestContext, String> {
    ConnectorRequestContext::try_new(
        ungoverned_connector_deadline(),
        stop,
        novarocks_connector_types::testkit::statement_operation_identity(),
    )
    .map_err(|error| error.to_string())
}

pub fn test_request_context() -> ConnectorRequestContext {
    connector_request_context(StopSource::new().view()).expect("test connector request context")
}

pub struct TestConnectorControlRegistry {
    active: std::sync::Mutex<
        std::collections::HashMap<
            novarocks_connector_types::CatalogName,
            Arc<novarocks_connector_api::connector::ConnectorControlBinding>,
        >,
    >,
}

impl Default for TestConnectorControlRegistry {
    fn default() -> Self {
        Self {
            active: std::sync::Mutex::new(std::collections::HashMap::new()),
        }
    }
}

impl novarocks_connector_api::connector::ConnectorControlResolver for TestConnectorControlRegistry {
    fn observe_current_binding(
        &self,
        catalog_name: &novarocks_connector_types::CatalogName,
    ) -> Result<
        novarocks_connector_types::LocalConnectorBindingKey,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .get(catalog_name)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    format!(
                        "connector control instance `{}` is not active",
                        catalog_name.as_str()
                    ),
                )
            })?;
        Ok(novarocks_connector_types::LocalConnectorBindingKey {
            catalog_name: binding.descriptor().catalog_name.clone(),
            incarnation: binding.incarnation(),
        })
    }

    fn observe_current_control_runtime(
        &self,
        catalog_name: &novarocks_connector_types::CatalogName,
    ) -> Result<
        novarocks_connector_types::ConnectorControlRuntimeId,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .get(catalog_name)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    format!(
                        "connector control instance `{}` is not active",
                        catalog_name.as_str()
                    ),
                )
            })?;
        Ok(binding.control_runtime_id())
    }

    fn acquire_current(
        &self,
        catalog_name: &novarocks_connector_types::CatalogName,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorControlPlanningPin,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .get(catalog_name)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    format!(
                        "connector control instance `{}` is not active",
                        catalog_name.as_str()
                    ),
                )
            })?;
        Ok(novarocks_connector_api::connector::ConnectorControlPlanningPin::new(binding, || {}))
    }
}

impl novarocks_connector_api::connector::ConnectorCatalogMutationResolver
    for TestConnectorControlRegistry
{
    fn acquire_current_mutation(
        &self,
        catalog_name: &novarocks_connector_types::CatalogName,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorCatalogMutationSession,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .get(catalog_name)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    format!(
                        "connector control instance `{}` has no active mutation binding",
                        catalog_name.as_str()
                    ),
                )
            })?;
        let mutation = binding.mutation().cloned().ok_or_else(|| {
            novarocks_connector_types::ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Unsupported,
                "test connector control binding has no mutation capability",
            )
        })?;
        novarocks_connector_api::connector::ConnectorCatalogMutationSession::new(
            binding.descriptor().clone(),
            binding.control_runtime_id(),
            binding.incarnation(),
            mutation,
            || {},
        )
    }

    fn acquire_exact_mutation(
        &self,
        control_runtime_id: novarocks_connector_types::ConnectorControlRuntimeId,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorCatalogMutationSession,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .values()
            .find(|binding| binding.control_runtime_id() == control_runtime_id)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    "exact connector control runtime is unavailable",
                )
            })?;
        let mutation = binding.mutation().cloned().ok_or_else(|| {
            novarocks_connector_types::ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Unsupported,
                "test connector control binding has no mutation capability",
            )
        })?;
        novarocks_connector_api::connector::ConnectorCatalogMutationSession::new(
            binding.descriptor().clone(),
            binding.control_runtime_id(),
            binding.incarnation(),
            mutation,
            || {},
        )
    }
}

impl novarocks_connector_api::connector::ConnectorDataMutationResolver
    for TestConnectorControlRegistry
{
    fn acquire_current_data_mutation(
        &self,
        catalog_name: &novarocks_connector_types::CatalogName,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorDataMutationSession,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .get(catalog_name)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    format!(
                        "connector control instance `{}` has no active data mutation binding",
                        catalog_name.as_str()
                    ),
                )
            })?;
        test_data_mutation_lease(binding)
    }

    fn acquire_exact_data_mutation(
        &self,
        control_runtime_id: novarocks_connector_types::ConnectorControlRuntimeId,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorDataMutationSession,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .values()
            .find(|binding| binding.control_runtime_id() == control_runtime_id)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    "exact connector data mutation generation is unavailable",
                )
            })?;
        test_data_mutation_lease(binding)
    }
}

fn test_data_mutation_lease(
    binding: Arc<novarocks_connector_api::connector::ConnectorControlBinding>,
) -> Result<
    novarocks_connector_api::connector::ConnectorDataMutationSession,
    novarocks_connector_types::ConnectorError,
> {
    let mutation = binding.data_mutation().cloned().ok_or_else(|| {
        novarocks_connector_types::ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Unsupported,
            "test connector control binding has no data mutation capability",
        )
    })?;
    let key = novarocks_connector_types::LocalConnectorBindingKey {
        catalog_name: binding.descriptor().catalog_name.clone(),
        incarnation: binding.incarnation(),
    };
    novarocks_connector_api::connector::ConnectorDataMutationSession::new(
        binding.descriptor().clone(),
        binding.control_runtime_id(),
        key.incarnation,
        Arc::clone(binding.metadata()),
        mutation,
        || {},
    )
}

impl novarocks_connector_api::connector::ConnectorMetadataMaintenanceResolver
    for TestConnectorControlRegistry
{
    fn acquire_current_metadata_maintenance(
        &self,
        catalog_name: &novarocks_connector_types::CatalogName,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceSession,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .get(catalog_name)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    format!(
                        "connector control instance `{}` has no active metadata maintenance binding",
                        catalog_name.as_str()
                    ),
                )
            })?;
        test_metadata_maintenance_lease(binding)
    }

    fn acquire_exact_metadata_maintenance(
        &self,
        control_runtime_id: novarocks_connector_types::ConnectorControlRuntimeId,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorMetadataMaintenanceSession,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .values()
            .find(|binding| binding.control_runtime_id() == control_runtime_id)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    "exact connector metadata maintenance generation is unavailable",
                )
            })?;
        test_metadata_maintenance_lease(binding)
    }
}

impl novarocks_connector_api::connector::ConnectorCleanupMaintenanceResolver
    for TestConnectorControlRegistry
{
    fn acquire_current_cleanup_maintenance(
        &self,
        catalog_name: &novarocks_connector_types::CatalogName,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorCleanupMaintenanceSession,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .get(catalog_name)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    "test connector cleanup binding is not active",
                )
            })?;
        test_cleanup_maintenance_lease(binding)
    }

    fn acquire_exact_cleanup_maintenance(
        &self,
        control_runtime_id: novarocks_connector_types::ConnectorControlRuntimeId,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorCleanupMaintenanceSession,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .values()
            .find(|binding| binding.control_runtime_id() == control_runtime_id)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    "exact test connector cleanup generation is unavailable",
                )
            })?;
        test_cleanup_maintenance_lease(binding)
    }
}

fn test_cleanup_maintenance_lease(
    binding: Arc<novarocks_connector_api::connector::ConnectorControlBinding>,
) -> Result<
    novarocks_connector_api::connector::ConnectorCleanupMaintenanceSession,
    novarocks_connector_types::ConnectorError,
> {
    let cleanup = binding.cleanup_maintenance().cloned().ok_or_else(|| {
        novarocks_connector_types::ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Unsupported,
            "test connector control binding has no cleanup maintenance capability",
        )
    })?;
    let key = novarocks_connector_types::LocalConnectorBindingKey {
        catalog_name: binding.descriptor().catalog_name.clone(),
        incarnation: binding.incarnation(),
    };
    novarocks_connector_api::connector::ConnectorCleanupMaintenanceSession::new(
        binding.descriptor().clone(),
        binding.control_runtime_id(),
        key.incarnation,
        Arc::clone(binding.metadata()),
        cleanup,
        || {},
    )
}

fn test_metadata_maintenance_lease(
    binding: Arc<novarocks_connector_api::connector::ConnectorControlBinding>,
) -> Result<
    novarocks_connector_api::connector::ConnectorMetadataMaintenanceSession,
    novarocks_connector_types::ConnectorError,
> {
    let maintenance = binding.metadata_maintenance().cloned().ok_or_else(|| {
        novarocks_connector_types::ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Unsupported,
            "test connector control binding has no metadata maintenance capability",
        )
    })?;
    let key = novarocks_connector_types::LocalConnectorBindingKey {
        catalog_name: binding.descriptor().catalog_name.clone(),
        incarnation: binding.incarnation(),
    };
    novarocks_connector_api::connector::ConnectorMetadataMaintenanceSession::new(
        binding.descriptor().clone(),
        binding.control_runtime_id(),
        key.incarnation,
        Arc::clone(binding.metadata()),
        maintenance,
        || {},
    )
}

impl novarocks_connector_api::connector::ConnectorDistributedRewriteResolver
    for TestConnectorControlRegistry
{
    fn acquire_current_distributed_rewrite(
        &self,
        catalog_name: &novarocks_connector_types::CatalogName,
    ) -> Result<
        novarocks_connector_api::connector::SharedConnectorDistributedRewrite,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .get(catalog_name)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    format!(
                        "connector control instance `{}` has no active distributed rewrite binding",
                        catalog_name.as_str()
                    ),
                )
            })?;
        test_distributed_rewrite_lease(binding)
    }

    fn acquire_exact_distributed_rewrite(
        &self,
        control_runtime_id: novarocks_connector_types::ConnectorControlRuntimeId,
    ) -> Result<
        novarocks_connector_api::connector::SharedConnectorDistributedRewrite,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .values()
            .find(|binding| binding.control_runtime_id() == control_runtime_id)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    "exact connector distributed rewrite generation is unavailable",
                )
            })?;
        test_distributed_rewrite_lease(binding)
    }
}

fn test_distributed_rewrite_lease(
    binding: Arc<novarocks_connector_api::connector::ConnectorControlBinding>,
) -> Result<
    novarocks_connector_api::connector::SharedConnectorDistributedRewrite,
    novarocks_connector_types::ConnectorError,
> {
    let rewrite = binding.distributed_rewrite().cloned().ok_or_else(|| {
        novarocks_connector_types::ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Unsupported,
            "test connector control binding has no distributed rewrite capability",
        )
    })?;
    let write = binding.write().cloned().ok_or_else(|| {
        novarocks_connector_types::ConnectorError::new(
            novarocks_connector_types::ConnectorErrorKind::Unsupported,
            "test connector control binding has no distributed write capability",
        )
    })?;
    novarocks_connector_api::connector::SharedConnectorDistributedRewrite::new(
        binding.descriptor().clone(),
        binding.control_runtime_id(),
        binding.incarnation(),
        novarocks_connector_api::connector::ConnectorControlPlanningPin::new(
            binding.clone(),
            || {},
        ),
        Arc::clone(binding.metadata()),
        Arc::clone(binding.planning()),
        rewrite,
        write,
        binding.execution_distribution().clone(),
        || {},
    )
}

impl novarocks_connector_api::connector::ConnectorStatisticsResolver
    for TestConnectorControlRegistry
{
    fn acquire_current_statistics(
        &self,
        catalog_name: &novarocks_connector_types::CatalogName,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorStatisticsSession,
        novarocks_connector_types::ConnectorError,
    > {
        let binding = self
            .active
            .lock()
            .map_err(|_| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::Internal,
                    "test connector control registry lock poisoned",
                )
            })?
            .get(catalog_name)
            .cloned()
            .ok_or_else(|| {
                novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::NotFound,
                    format!(
                        "connector control instance `{}` has no active statistics binding",
                        catalog_name.as_str()
                    ),
                )
            })?;
        let statistics = binding.statistics().cloned().ok_or_else(|| {
            novarocks_connector_types::ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Unsupported,
                "test connector control binding has no statistics capability",
            )
        })?;
        novarocks_connector_api::connector::ConnectorStatisticsSession::new(
            binding.descriptor().clone(),
            binding.incarnation(),
            statistics,
            || {},
        )
    }
}

impl novarocks_connector_api::connector::ConnectorControlRegistry for TestConnectorControlRegistry {}

impl TestConnectorControlRegistry {
    pub fn register(
        &self,
        binding: novarocks_connector_api::connector::ConnectorControlBinding,
    ) -> Result<(), novarocks_connector_types::ConnectorError> {
        let catalog_name = binding.descriptor().catalog_name.clone();
        let incarnation = binding.incarnation();
        let mut active = self.active.lock().map_err(|_| {
            novarocks_connector_types::ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::Internal,
                "test connector control registry lock poisoned",
            )
        })?;
        if let Some(existing) = active.get(&catalog_name) {
            if existing.incarnation() == incarnation {
                return Ok(());
            }
            return Err(novarocks_connector_types::ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                format!(
                    "connector control instance `{}` already has an active generation",
                    catalog_name.as_str()
                ),
            ));
        }
        active.insert(catalog_name, Arc::new(binding));
        Ok(())
    }
}
