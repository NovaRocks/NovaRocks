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

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use crate::{
    CatalogConfigurationObservation, CatalogGenerationError, CatalogGenerationOwner,
    CatalogGenerationPin, CatalogLogicalConfig, CatalogRuntimeObservation,
    PreparedCatalogGeneration,
};

use novarocks_connector_api::connector::{
    ConnectorCatalogMutationResolver, ConnectorCatalogMutationSession,
    ConnectorCleanupMaintenanceResolver, ConnectorCleanupMaintenanceSession,
    ConnectorControlBinding, ConnectorControlPlanningPin, ConnectorControlRegistry,
    ConnectorControlResolver, ConnectorDataMutationResolver, ConnectorDataMutationSession,
    ConnectorDistributedRewriteResolver, ConnectorMetadataMaintenanceResolver,
    ConnectorMetadataMaintenanceSession, ConnectorStatisticsResolver, ConnectorStatisticsSession,
    ConnectorWrite, SharedConnectorDistributedRewrite,
};
use novarocks_connector_api::connector::{
    ConnectorControlReadBinding, ConnectorControlRoleBinding, ConnectorControlRoleBindingFactory,
    ConnectorControlWriteBinding,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogName, ConnectorControlRuntimeId, ConnectorError, ConnectorErrorKind,
    ConnectorName, LocalConnectorBindingKey,
};

/// FE process owner of logical Connector control generations. It contains no
/// BE reader/runtime state and exposes only a narrow planning resolver to core.
#[derive(Clone)]
// Design: ADR-0130 (docs/adr/ADR-0130-connector-role-binding-generation-ownership.md)
pub struct ConnectorControlHost {
    user_groups: Arc<dyn novarocks_access_control::UserGroups>,
    access_control: Arc<dyn novarocks_access_control::SystemAccessControl>,
    generations: CatalogGenerationOwner<ControlGeneration>,
    /// Serializes lifecycle mutations without storing any generation facts.
    /// `CatalogGenerationOwner` remains the sole routing and retention owner.
    lifecycle: Arc<Mutex<()>>,
    role_factories: Arc<BTreeMap<ConnectorName, Arc<dyn ConnectorControlRoleBindingFactory>>>,
}

/// Catalog facts published atomically with their control binding.
pub(crate) struct PublishedCatalog {
    pub(crate) observation: CatalogRuntimeObservation,
    pub(crate) configuration: Arc<CatalogLogicalConfig>,
}

/// Keeps the removed generation alive until the caller has observed the
/// outcome and released its own publication locks.
pub(crate) struct RetiredCatalog {
    _pin: CatalogGenerationPin<ControlGeneration>,
}

// Design: ADR-0017 (docs/adr/ADR-0017-connector-catalog-mutation-outcomes.md)
struct ControlGeneration {
    binding: Arc<ConnectorControlBinding>,
    /// A planning pin resolves its typed read capabilities from this same generation.
    role_binding: Option<Arc<ConnectorControlRoleBinding>>,
    published: PublishedCatalog,
}

impl ControlGeneration {
    fn binding_key(&self) -> LocalConnectorBindingKey {
        LocalConnectorBindingKey {
            catalog_name: self.binding.descriptor().catalog_name.clone(),
            incarnation: self.binding.incarnation(),
        }
    }
}

#[allow(
    dead_code,
    reason = "Retained for target-specific coordinator integration and regression coverage."
)]
impl ConnectorControlHost {
    pub(crate) fn current_catalog(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<Option<CatalogConfigurationObservation>, ConnectorError> {
        let pin = match self.generations.acquire_current(catalog_name) {
            Ok(pin) => pin,
            Err(CatalogGenerationError::NotFound) => return Ok(None),
            Err(error) => return Err(map_generation_error(error)),
        };
        let generation = pin.runtime();
        Ok(Some(CatalogConfigurationObservation {
            runtime: generation.published.observation.clone(),
            control_runtime_id: pin.runtime_id(),
            configuration: Arc::clone(&generation.published.configuration),
            session_defaults: Arc::clone(generation.binding.session_defaults()),
            binding_key: generation.binding_key(),
        }))
    }

    pub(crate) fn current_catalog_names(&self) -> Result<BTreeSet<CatalogName>, ConnectorError> {
        self.generations
            .current_names()
            .map_err(map_generation_error)
    }

    pub(crate) fn current_catalog_handles(
        &self,
    ) -> Result<BTreeMap<CatalogHandle, ConnectorName>, ConnectorError> {
        self.generations
            .current_handles(|generation| generation.published.observation.connector_name.clone())
            .map_err(map_generation_error)
    }

    pub fn new() -> Self {
        Self::from_factory_map(BTreeMap::new())
    }

    /// Creates the production host from exactly one complete role factory per
    /// connector.  Connector code is selected at composition time; request
    /// paths can only acquire already-published exact generations.
    pub fn with_role_factories(
        factories: Vec<Arc<dyn ConnectorControlRoleBindingFactory>>,
    ) -> Result<Self, ConnectorError> {
        let mut factory_map = BTreeMap::new();
        for factory in factories {
            let connector_name = factory.connector_name();
            if factory_map
                .insert(connector_name.clone(), factory)
                .is_some()
            {
                return Err(invalid(format!(
                    "duplicate connector control role factory for connector `{}`",
                    connector_name.as_str()
                )));
            }
        }
        Ok(Self::from_factory_map(factory_map))
    }

    fn from_factory_map(
        role_factories: BTreeMap<ConnectorName, Arc<dyn ConnectorControlRoleBindingFactory>>,
    ) -> Self {
        Self {
            user_groups: Arc::new(novarocks_access_control::NoUserGroups),
            access_control: Arc::new(novarocks_access_control_rules::DefaultSystemAccessControl),
            generations: CatalogGenerationOwner::new(),
            lifecycle: Arc::new(Mutex::new(())),
            role_factories: Arc::new(role_factories),
        }
    }

    /// Configure before sharing the host or attaching system policies.
    #[cfg(any(test, novarocks_dev_controls))]
    pub fn with_retirement_observer(
        mut self,
        observer: impl Fn(ConnectorControlRuntimeId) + Send + Sync + 'static,
    ) -> Self {
        self.generations = self
            .generations
            .with_retirement_observer(move |runtime_id, _, _| observer(runtime_id));
        self
    }

    /// Bind the ordered system policies to this host's published FE generations.
    /// The resolver clones the policy while the generation is pinned. No catalog
    /// lock or generation pin is held while a policy waits for its source.
    pub fn with_system_policies(
        mut self,
        policies: Vec<Arc<dyn novarocks_access_control::SystemAccessControl>>,
    ) -> Result<Self, String> {
        use novarocks_access_control::AccessError;
        let generations = self.generations.clone();
        self.access_control = Arc::new(novarocks_access_control_rules::AccessControlManager::new(
            policies,
            move |name| {
                use novarocks_catalog_types::naming::{DEFAULT_CATALOG, SYSTEM_CATALOG};
                if matches!(name, DEFAULT_CATALOG | SYSTEM_CATALOG) {
                    return Ok(None);
                }
                let unavailable = || {
                    AccessError::SourceUnavailable(format!(
                        "Access control for catalog {name} is unavailable"
                    ))
                };
                let catalog = CatalogName::parse(name).map_err(|_| unavailable())?;
                let generation = generations
                    .acquire_current(&catalog)
                    .map_err(|_| unavailable())?;
                let binding = generation
                    .runtime()
                    .role_binding
                    .as_ref()
                    .ok_or_else(unavailable)?;
                Ok(Some(binding.access_control().clone()))
            },
        )?);
        Ok(self)
    }

    pub fn with_user_groups(
        mut self,
        groups: Arc<dyn novarocks_access_control::UserGroups>,
    ) -> Self {
        self.user_groups = groups;
        self
    }

    pub fn user_groups(&self) -> Arc<dyn novarocks_access_control::UserGroups> {
        self.user_groups.clone()
    }

    pub fn access_control(&self) -> Arc<dyn novarocks_access_control::SystemAccessControl> {
        self.access_control.clone()
    }

    /// Resolve the one factory selected for a connector during composition.
    /// The returned object owns no host state and cannot publish a generation
    /// by itself.
    pub fn role_factory(
        &self,
        connector_name: &ConnectorName,
    ) -> Result<Arc<dyn ConnectorControlRoleBindingFactory>, ConnectorError> {
        self.role_factories
            .get(connector_name)
            .cloned()
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::NotFound,
                    format!(
                        "connector control role factory for connector `{}` is not installed",
                        connector_name.as_str()
                    ),
                )
            })
    }

    /// Check a desired execution definition without rebinding an admitted
    /// caller. Configuration changes within one source entry require a new
    /// generation even when the source entry identity has not changed.
    pub fn has_current_definition(&self, handle: &CatalogHandle) -> Result<bool, ConnectorError> {
        let generation = self.current_generation(handle.catalog_name())?;
        Ok(generation.runtime().binding.execution_catalog_handle() == Some(handle))
    }

    /// Every exact catalog handle still protected by this FE process.
    ///
    /// Retiring generations remain present until their last planning or effect
    /// lease drains. Callers combine this with one complete desired-state
    /// snapshot before issuing a best-effort BE prune.
    pub fn reachable_catalog_handles(&self) -> Result<BTreeSet<CatalogHandle>, ConnectorError> {
        self.generations
            .retained_handles()
            .map(|handles| handles.into_iter().collect())
            .map_err(map_generation_error)
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub(crate) fn register_test_binding(
        &self,
        binding: ConnectorControlBinding,
        published: PublishedCatalog,
    ) -> Result<(), ConnectorError> {
        self.register_generation(prepare_control_generation(
            Arc::new(binding),
            None,
            published,
        ))
    }

    /// Publish one complete generation, including the facts used by catalog
    /// admission and every capability queried through a planning pin.
    pub(crate) fn register_role_binding(
        &self,
        role_binding: ConnectorControlRoleBinding,
        published: PublishedCatalog,
    ) -> Result<(), ConnectorError> {
        let role_binding = Arc::new(role_binding);
        self.register_generation(prepare_control_generation(
            role_binding.control_arc(),
            Some(role_binding),
            published,
        ))
    }

    fn register_generation(
        &self,
        prepared: PreparedCatalogGeneration<ControlGeneration>,
    ) -> Result<(), ConnectorError> {
        let _lifecycle = self.lock_lifecycle()?;
        self.generations
            .publish(prepared)
            .map_err(map_generation_error)?;
        Ok(())
    }

    /// Returns the connector read group carried by the exact generation already
    /// retained by `planning_pin`.  This is a snapshot lookup only; it does
    /// not acquire another host lease or consult a parallel typed registry.
    pub fn read_for_planning_pin(
        &self,
        planning_pin: &ConnectorControlPlanningPin,
    ) -> Result<ConnectorControlReadBinding, ConnectorError> {
        let runtime_id = planning_pin.binding().control_runtime_id();
        let generation = self.exact_generation(runtime_id)?;
        if !Arc::ptr_eq(&generation.runtime().binding, planning_pin.binding()) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::InvalidRequest,
                "connector control planning pin does not match the host generation",
            ));
        }
        generation
            .runtime()
            .role_binding
            .as_ref()
            .and_then(|binding| binding.read().cloned())
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "connector control generation has no connector read capability",
                )
            })
    }

    /// Close current-name admission while preserving all existing exact pins.
    pub(crate) fn retire_current(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<RetiredCatalog, ConnectorError> {
        let _lifecycle = self.lock_lifecycle()?;
        let pin = self
            .generations
            .retire_current(catalog_name, None)
            .map_err(map_generation_error)?;
        Ok(RetiredCatalog { _pin: pin })
    }

    fn acquire(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorControlPlanningPin, ConnectorError> {
        let generation = self.current_generation(catalog_name)?;
        let binding = Arc::clone(&generation.runtime().binding);
        Ok(ConnectorControlPlanningPin::new(binding, move || {
            drop(generation);
        }))
    }

    fn acquire_mutation(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorCatalogMutationSession, ConnectorError> {
        let generation = self.current_generation(catalog_name)?;
        Self::build_mutation_lease(generation)
    }

    fn acquire_exact_mutation(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<ConnectorCatalogMutationSession, ConnectorError> {
        let generation = self.exact_generation(control_runtime_id)?;
        Self::build_mutation_lease(generation)
    }

    fn build_mutation_lease(
        generation: CatalogGenerationPin<ControlGeneration>,
    ) -> Result<ConnectorCatalogMutationSession, ConnectorError> {
        let control_runtime_id = generation.runtime_id();
        let (descriptor, connector_incarnation, mutation) = {
            let binding = &generation.runtime().binding;
            let mutation = binding.mutation().cloned().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "connector control generation has no catalog mutation capability",
                )
            })?;
            (
                binding.descriptor().clone(),
                binding.incarnation(),
                mutation,
            )
        };
        ConnectorCatalogMutationSession::new(
            descriptor,
            control_runtime_id,
            connector_incarnation,
            mutation,
            move || drop(generation),
        )
    }

    fn acquire_current_data_mutation(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorDataMutationSession, ConnectorError> {
        let generation = self.current_generation(catalog_name)?;
        Self::build_data_mutation_lease(generation)
    }

    fn acquire_exact_data_mutation(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<ConnectorDataMutationSession, ConnectorError> {
        let generation = self.exact_generation(control_runtime_id)?;
        Self::build_data_mutation_lease(generation)
    }

    fn build_data_mutation_lease(
        generation: CatalogGenerationPin<ControlGeneration>,
    ) -> Result<ConnectorDataMutationSession, ConnectorError> {
        let control_runtime_id = generation.runtime_id();
        let (descriptor, connector_incarnation, metadata, mutation) = {
            let binding = &generation.runtime().binding;
            let mutation = binding.data_mutation().cloned().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "connector control generation has no data mutation capability",
                )
            })?;
            (
                binding.descriptor().clone(),
                binding.incarnation(),
                Arc::clone(binding.metadata()),
                mutation,
            )
        };
        ConnectorDataMutationSession::new(
            descriptor,
            control_runtime_id,
            connector_incarnation,
            metadata,
            mutation,
            move || drop(generation),
        )
    }

    fn acquire_current_metadata_maintenance(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorMetadataMaintenanceSession, ConnectorError> {
        let generation = self.current_generation(catalog_name)?;
        Self::build_metadata_maintenance_lease(generation)
    }

    fn acquire_exact_metadata_maintenance(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<ConnectorMetadataMaintenanceSession, ConnectorError> {
        let generation = self.exact_generation(control_runtime_id)?;
        Self::build_metadata_maintenance_lease(generation)
    }

    fn build_metadata_maintenance_lease(
        generation: CatalogGenerationPin<ControlGeneration>,
    ) -> Result<ConnectorMetadataMaintenanceSession, ConnectorError> {
        let control_runtime_id = generation.runtime_id();
        let (descriptor, connector_incarnation, metadata, maintenance) = {
            let binding = &generation.runtime().binding;
            let maintenance = binding.metadata_maintenance().cloned().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "connector control generation has no metadata maintenance capability",
                )
            })?;
            (
                binding.descriptor().clone(),
                binding.incarnation(),
                Arc::clone(binding.metadata()),
                maintenance,
            )
        };
        ConnectorMetadataMaintenanceSession::new(
            descriptor,
            control_runtime_id,
            connector_incarnation,
            metadata,
            maintenance,
            move || drop(generation),
        )
    }

    fn acquire_current_cleanup_maintenance(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorCleanupMaintenanceSession, ConnectorError> {
        let generation = self.current_generation(catalog_name)?;
        Self::build_cleanup_maintenance_lease(generation)
    }

    fn acquire_exact_cleanup_maintenance(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<ConnectorCleanupMaintenanceSession, ConnectorError> {
        let generation = self.exact_generation(control_runtime_id)?;
        Self::build_cleanup_maintenance_lease(generation)
    }

    /// Acquires metadata and cleanup from one exact control generation. Cleanup
    /// is FE-only and its lease keeps a retiring generation alive for replay of
    /// immutable prepared evidence; it never substitutes a current generation.
    fn build_cleanup_maintenance_lease(
        generation: CatalogGenerationPin<ControlGeneration>,
    ) -> Result<ConnectorCleanupMaintenanceSession, ConnectorError> {
        let control_runtime_id = generation.runtime_id();
        let (descriptor, connector_incarnation, metadata, cleanup) = {
            let binding = &generation.runtime().binding;
            let cleanup = binding.cleanup_maintenance().cloned().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "connector control generation has no cleanup maintenance capability",
                )
            })?;
            (
                binding.descriptor().clone(),
                binding.incarnation(),
                Arc::clone(binding.metadata()),
                cleanup,
            )
        };
        ConnectorCleanupMaintenanceSession::new(
            descriptor,
            control_runtime_id,
            connector_incarnation,
            metadata,
            cleanup,
            move || drop(generation),
        )
    }

    fn acquire_current_distributed_rewrite(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<SharedConnectorDistributedRewrite, ConnectorError> {
        let generation = self.current_generation(catalog_name)?;
        self.build_distributed_rewrite_lease(generation)
    }

    fn acquire_exact_distributed_rewrite(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<SharedConnectorDistributedRewrite, ConnectorError> {
        let generation = self.exact_generation(control_runtime_id)?;
        self.build_distributed_rewrite_lease(generation)
    }

    /// Acquire the metadata, rewrite planning, write-control, and execution
    /// distribution capabilities from exactly one registered generation. The
    /// resulting lease and its derived planning pin retain the same exact
    /// generation rather than acquiring a separate current generation.
    fn build_distributed_rewrite_lease(
        &self,
        generation: CatalogGenerationPin<ControlGeneration>,
    ) -> Result<SharedConnectorDistributedRewrite, ConnectorError> {
        let control_runtime_id = generation.runtime_id();
        let (
            binding,
            descriptor,
            connector_incarnation,
            metadata,
            planning,
            rewrite,
            write,
            distribution,
        ) = {
            let control = generation.runtime();
            let rewrite = control
                .binding
                .distributed_rewrite()
                .cloned()
                .ok_or_else(|| {
                    ConnectorError::new(
                        ConnectorErrorKind::Unsupported,
                        "connector control generation has no distributed rewrite capability",
                    )
                })?;
            let write = control.binding.write().cloned().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "connector control generation has no distributed write capability",
                )
            })?;
            (
                Arc::clone(&control.binding),
                control.binding.descriptor().clone(),
                control.binding.incarnation(),
                Arc::clone(control.binding.metadata()),
                Arc::clone(control.binding.planning()),
                rewrite,
                write,
                Arc::clone(control.binding.execution_distribution()),
            )
        };
        let planning_generation = self.exact_generation(control_runtime_id)?;
        let planning_pin = ConnectorControlPlanningPin::new(binding, move || {
            drop(planning_generation);
        });
        SharedConnectorDistributedRewrite::new(
            descriptor,
            control_runtime_id,
            connector_incarnation,
            planning_pin,
            metadata,
            planning,
            rewrite,
            write,
            distribution,
            move || drop(generation),
        )
    }

    fn acquire_write(&self, catalog_name: &CatalogName) -> Result<ConnectorWrite, ConnectorError> {
        let generation = self.current_generation(catalog_name)?;
        let runtime_id = generation.runtime_id();
        let (write, connector_name, distribution, catalog_properties, binding_key) = {
            let control = generation.runtime();
            let write = control.binding.write().cloned().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "connector control generation has no distributed write capability",
                )
            })?;
            let connector_name = control.binding.descriptor().connector_name.clone();
            let distribution = control.binding.execution_distribution().clone();
            let catalog_properties = control.binding.catalog_properties()?.clone();
            (
                write,
                connector_name,
                distribution,
                catalog_properties,
                control.binding_key(),
            )
        };
        ConnectorWrite::new_with_execution_distribution(
            runtime_id,
            binding_key,
            write,
            connector_name,
            distribution,
            move || drop(generation),
        )
        .and_then(|lease| lease.with_catalog_properties(catalog_properties))
    }

    /// Acquire the complete typed write group of the generation a caller has
    /// already retained.
    ///
    /// A write must commit through the same incarnation that planned it, so the
    /// generation is named explicitly rather than resolved as "whatever is
    /// active now": between planning and commit the active generation can be
    /// replaced, and committing through the replacement would attach staged
    /// work to a runtime that never admitted it. Callers pass the runtime id of
    /// the planning pin they are already holding.
    pub fn acquire_exact_write_stack(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<ConnectorWriteStackPin, ConnectorError> {
        let generation = self.exact_generation(control_runtime_id)?;
        Self::build_write_stack_lease(generation)
    }

    /// Acquire the complete typed write group of the currently active
    /// generation.
    ///
    /// Only for a caller that has not already pinned one; anything that planned
    /// against a retained generation must use [`Self::acquire_exact_write_stack`].
    pub fn acquire_current_write_stack(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorWriteStackPin, ConnectorError> {
        let generation = self.current_generation(catalog_name)?;
        Self::build_write_stack_lease(generation)
    }

    fn build_write_stack_lease(
        generation: CatalogGenerationPin<ControlGeneration>,
    ) -> Result<ConnectorWriteStackPin, ConnectorError> {
        let control_runtime_id = generation.runtime_id();
        let group = generation
            .runtime()
            .role_binding
            .as_ref()
            .and_then(|binding| binding.write().cloned())
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "connector control generation has no distributed write capability",
                )
            })?;
        Ok(ConnectorWriteStackPin::new(
            control_runtime_id,
            group,
            move || drop(generation),
        ))
    }

    fn acquire_statistics(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorStatisticsSession, ConnectorError> {
        let generation = self.current_generation(catalog_name)?;
        let (descriptor, incarnation, statistics) = {
            let binding = &generation.runtime().binding;
            let statistics = binding.statistics().cloned().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "connector control generation has no statistics capability",
                )
            })?;
            (
                binding.descriptor().clone(),
                binding.incarnation(),
                statistics,
            )
        };
        ConnectorStatisticsSession::new(descriptor, incarnation, statistics, move || {
            drop(generation);
        })
    }

    fn current_generation(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<CatalogGenerationPin<ControlGeneration>, ConnectorError> {
        self.generations
            .acquire_current(catalog_name)
            .map_err(map_generation_error)
    }

    fn exact_generation(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<CatalogGenerationPin<ControlGeneration>, ConnectorError> {
        self.generations
            .acquire_runtime(control_runtime_id)
            .map_err(map_generation_error)
    }

    fn lock_lifecycle(&self) -> Result<std::sync::MutexGuard<'_, ()>, ConnectorError> {
        self.lifecycle.lock().map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                "connector control lifecycle lock poisoned",
            )
        })
    }
}
impl ConnectorControlResolver for ConnectorControlHost {
    fn observe_current_binding(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<LocalConnectorBindingKey, ConnectorError> {
        let generation = self.current_generation(catalog_name)?;
        Ok(generation.runtime().binding_key())
    }

    fn observe_current_control_runtime(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorControlRuntimeId, ConnectorError> {
        Ok(self.current_generation(catalog_name)?.runtime_id())
    }

    fn acquire_current(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorControlPlanningPin, ConnectorError> {
        self.acquire(catalog_name)
    }
}

impl ConnectorCatalogMutationResolver for ConnectorControlHost {
    fn acquire_current_mutation(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorCatalogMutationSession, ConnectorError> {
        self.acquire_mutation(catalog_name)
    }

    fn acquire_exact_mutation(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<ConnectorCatalogMutationSession, ConnectorError> {
        Self::acquire_exact_mutation(self, control_runtime_id)
    }
}

impl ConnectorDataMutationResolver for ConnectorControlHost {
    fn acquire_current_data_mutation(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorDataMutationSession, ConnectorError> {
        Self::acquire_current_data_mutation(self, catalog_name)
    }

    fn acquire_exact_data_mutation(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<ConnectorDataMutationSession, ConnectorError> {
        Self::acquire_exact_data_mutation(self, control_runtime_id)
    }
}

impl ConnectorMetadataMaintenanceResolver for ConnectorControlHost {
    fn acquire_current_metadata_maintenance(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorMetadataMaintenanceSession, ConnectorError> {
        Self::acquire_current_metadata_maintenance(self, catalog_name)
    }

    fn acquire_exact_metadata_maintenance(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<ConnectorMetadataMaintenanceSession, ConnectorError> {
        Self::acquire_exact_metadata_maintenance(self, control_runtime_id)
    }
}

impl ConnectorCleanupMaintenanceResolver for ConnectorControlHost {
    fn acquire_current_cleanup_maintenance(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorCleanupMaintenanceSession, ConnectorError> {
        Self::acquire_current_cleanup_maintenance(self, catalog_name)
    }

    fn acquire_exact_cleanup_maintenance(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<ConnectorCleanupMaintenanceSession, ConnectorError> {
        Self::acquire_exact_cleanup_maintenance(self, control_runtime_id)
    }
}

impl ConnectorDistributedRewriteResolver for ConnectorControlHost {
    fn acquire_current_distributed_rewrite(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<SharedConnectorDistributedRewrite, ConnectorError> {
        Self::acquire_current_distributed_rewrite(self, catalog_name)
    }

    fn acquire_exact_distributed_rewrite(
        &self,
        control_runtime_id: ConnectorControlRuntimeId,
    ) -> Result<SharedConnectorDistributedRewrite, ConnectorError> {
        Self::acquire_exact_distributed_rewrite(self, control_runtime_id)
    }
}

impl ConnectorStatisticsResolver for ConnectorControlHost {
    fn acquire_current_statistics(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<ConnectorStatisticsSession, ConnectorError> {
        self.acquire_statistics(catalog_name)
    }
}

impl ConnectorControlRegistry for ConnectorControlHost {}

/// A retained hold on one exact generation's complete typed write group.
///
/// The generation cannot retire out from under an in-flight write while this
/// lease lives, which is what makes "the recipe that planned the write and the
/// authority that commits it are the same generation" a fact rather than a
/// hope. The commit authority itself is reached only through `session()`, and
/// there is deliberately no way to clone the lease into another owner.
pub struct ConnectorWriteStackPin {
    control_runtime_id: ConnectorControlRuntimeId,
    group: ConnectorControlWriteBinding,
    release: Option<Box<dyn FnOnce() + Send + Sync>>,
}

impl ConnectorWriteStackPin {
    pub(crate) fn new(
        control_runtime_id: ConnectorControlRuntimeId,
        group: ConnectorControlWriteBinding,
        release: impl FnOnce() + Send + Sync + 'static,
    ) -> Self {
        Self {
            control_runtime_id,
            group,
            release: Some(Box::new(release)),
        }
    }

    pub const fn control_runtime_id(&self) -> ConnectorControlRuntimeId {
        self.control_runtime_id
    }

    /// The begin/finish/abort/reconcile authority. Coordinator only.
    pub fn session(
        &self,
    ) -> Arc<dyn novarocks_connector_api::connector::write_stack::ConnectorWriteControl> {
        self.group.session()
    }

    /// Encodes a logical recipe for submission. It cannot decode one back.
    pub fn handle_encoder(
        &self,
    ) -> Arc<dyn novarocks_connector_api::connector::ConnectorWriteHandleWireEncoder> {
        self.group.handle_encoder()
    }

    /// Decodes a staged artifact the backends reported. It cannot forge one.
    pub fn fragment_decoder(
        &self,
    ) -> Arc<dyn novarocks_connector_api::connector::ConnectorWriteFragmentWireDecoder> {
        self.group.fragment_decoder()
    }
}

impl Drop for ConnectorWriteStackPin {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            release();
        }
    }
}

impl std::fmt::Debug for ConnectorWriteStackPin {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectorWriteStackPin")
            .field("control_runtime_id", &self.control_runtime_id)
            .finish_non_exhaustive()
    }
}

fn prepare_control_generation(
    binding: Arc<ConnectorControlBinding>,
    role_binding: Option<Arc<ConnectorControlRoleBinding>>,
    published: PublishedCatalog,
) -> PreparedCatalogGeneration<ControlGeneration> {
    let runtime_id = binding.control_runtime_id();
    let generation = ControlGeneration {
        binding,
        role_binding,
        published,
    };
    match generation.binding.execution_catalog_handle().cloned() {
        Some(handle) => PreparedCatalogGeneration::new(runtime_id, handle, generation),
        None => PreparedCatalogGeneration::without_execution_handle(
            runtime_id,
            generation.binding.descriptor().catalog_name.clone(),
            generation,
        ),
    }
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message)
}

fn map_generation_error(error: CatalogGenerationError) -> ConnectorError {
    let kind = match error {
        CatalogGenerationError::NotFound => ConnectorErrorKind::NotFound,
        CatalogGenerationError::DuplicateRuntime | CatalogGenerationError::DuplicateName => {
            ConnectorErrorKind::InvalidRequest
        }
        CatalogGenerationError::LeaseOverflow => ConnectorErrorKind::ResourceExhausted,
        CatalogGenerationError::CorruptOwner | CatalogGenerationError::OwnerUnavailable => {
            ConnectorErrorKind::Internal
        }
    };
    ConnectorError::new(kind, error.to_string())
}

impl Default for ConnectorControlHost {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "control_host_tests.rs"]
mod integration_tests;

impl novarocks_query::connector_read_facts::PlanningReads for ConnectorControlHost {
    fn read_for_planning_pin(
        &self,
        pin: &ConnectorControlPlanningPin,
    ) -> Result<ConnectorControlReadBinding, ConnectorError> {
        self.read_for_planning_pin(pin)
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::*;
    use crate::test_support::{
        register_binding, retire_current, test_control_binding, test_control_binding_for,
    };

    fn request_context() -> novarocks_connector_api::connector::ConnectorRequestContext {
        novarocks_connector_api::connector::ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            novarocks_resource_api::stop::StopSource::new().view(),
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("context")
    }

    #[test]
    fn a_read_only_control_binding_refuses_distributed_writes() {
        let host = ConnectorControlHost::new();
        let control = test_control_binding(1);
        let catalog_name = control.descriptor().catalog_name.clone();
        register_binding(&host, control).expect("register read-only generation");
        let planning_pin = host.acquire_current(&catalog_name).expect("planning pin");

        let typed_error = host
            .acquire_exact_write_stack(planning_pin.control_runtime_id())
            .expect_err("control binding has no distributed write capability");
        assert_eq!(typed_error.kind(), ConnectorErrorKind::Unsupported);
    }

    #[test]
    fn observing_current_binding_does_not_require_a_planning_pin() {
        let host = ConnectorControlHost::new();
        let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
        let binding = test_control_binding(7);
        let control_runtime_id = binding.control_runtime_id();
        register_binding(&host, binding).expect("register generation");

        assert_eq!(
            host.observe_current_binding(&catalog_name)
                .expect("observe active generation")
                .incarnation
                .to_bytes(),
            [7; 16]
        );
        assert_eq!(
            host.observe_current_control_runtime(&catalog_name)
                .expect("observe active control runtime"),
            control_runtime_id
        );
        let planning_pin = host.acquire_current(&catalog_name).expect("planning pin");
        assert_eq!(planning_pin.control_runtime_id(), control_runtime_id);
        drop(planning_pin);
        retire_current(&host, &catalog_name).expect("retire unleased generation");
        assert!(
            host.exact_generation(control_runtime_id).is_err(),
            "an observation must not keep a retiring generation live"
        );
    }

    #[test]
    fn planning_pin_keeps_the_original_generation_after_replacement() {
        let host = ConnectorControlHost::new();
        let first = test_control_binding(1);
        let selected_catalog_name = first.descriptor().catalog_name.clone();
        let first_incarnation = first.incarnation();
        let runtime_id = first.control_runtime_id();
        register_binding(&host, first).expect("register first generation");
        let pin = host
            .acquire_current(&selected_catalog_name)
            .expect("acquire first pin");
        let declaration = pin
            .binding()
            .local_connector_binding(&request_context())
            .expect("declaration");
        assert_eq!(
            declaration.binding_key().incarnation(),
            first_incarnation.to_bytes()
        );

        retire_current(&host, &selected_catalog_name).expect("retire first generation");
        register_binding(
            &host,
            test_control_binding_for(selected_catalog_name.clone(), 2),
        )
        .expect("register replacement generation");
        assert_eq!(pin.binding().incarnation(), first_incarnation);
        assert!(host.exact_generation(runtime_id).is_ok());
        drop(pin);
        assert!(host.exact_generation(runtime_id).is_err());

        assert_ne!(
            host.acquire_current(&selected_catalog_name)
                .expect("acquire replacement")
                .binding()
                .incarnation(),
            first_incarnation
        );
    }
}
