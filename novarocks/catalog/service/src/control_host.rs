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
    CatalogGenerationError, CatalogGenerationOwner, CatalogGenerationPin, PreparedCatalogGeneration,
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
    restrict_materialized_views: bool,
    generations: CatalogGenerationOwner<ControlGeneration>,
    /// Serializes lifecycle mutations without storing any generation facts.
    /// `CatalogGenerationOwner` remains the sole routing and retention owner.
    lifecycle: Arc<Mutex<()>>,
    compatibility: Arc<Mutex<CompatibilityState>>,
    role_factories: Arc<BTreeMap<ConnectorName, Arc<dyn ConnectorControlRoleBindingFactory>>>,
}

#[derive(Default)]
struct CompatibilityState {
    /// Temporary bridge for the legacy FE effect contract.
    /// It is not a control-generation owner and is removed with that contract.
    legacy_execution_index: BTreeMap<LocalConnectorBindingKey, ConnectorControlRuntimeId>,
    /// Compatibility-only evidence retained until the FE effect contract stops
    /// carrying legacy execution keys. It never drives BE retirement.
    installed_backends: BTreeMap<LocalConnectorBindingKey, BTreeSet<String>>,
    ready_retires: Vec<ConnectorControlRetirement>,
}

impl CompatibilityState {
    fn runtime_for_legacy_effect(
        &self,
        key: &LocalConnectorBindingKey,
    ) -> Result<ConnectorControlRuntimeId, ConnectorError> {
        self.legacy_execution_index
            .get(key)
            .copied()
            .ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::NotFound,
                    "connector legacy effect generation is not registered",
                )
            })
    }
}

// Design: ADR-0017 (docs/adr/ADR-0017-connector-catalog-mutation-outcomes.md)
struct ControlGeneration {
    binding: Arc<ConnectorControlBinding>,
    /// The complete role generation is the only connector read authority.  The
    /// generic binding remains separately stored only while legacy SPI callers
    /// still consume it; a planning pin always resolves the typed group from
    /// this same exact generation rather than through a second registry.
    role_binding: Option<Arc<ConnectorControlRoleBinding>>,
    legacy_execution_key: LocalConnectorBindingKey,
}

/// Compatibility-only retirement evidence for the remaining FE effect bridge.
/// It is local bookkeeping; BE catalog eviction is driven only by complete
/// reachability snapshots and `PruneCatalogs`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConnectorControlRetirement {
    pub key: LocalConnectorBindingKey,
    pub installed_backends: Vec<String>,
}

#[allow(
    dead_code,
    reason = "Retained for target-specific coordinator integration and regression coverage."
)]
impl ConnectorControlHost {
    pub(crate) fn observe_configuration_binding(
        &self,
        catalog_name: &CatalogName,
    ) -> Result<
        (
            LocalConnectorBindingKey,
            ConnectorControlRuntimeId,
            Arc<novarocks_connector_api::connector::ConnectorSessionDefaults>,
        ),
        ConnectorError,
    > {
        let generation = self.current_generation(catalog_name)?;
        Ok((
            generation.runtime().legacy_execution_key.clone(),
            generation.runtime_id(),
            generation.runtime().binding.session_defaults().clone(),
        ))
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
        let compatibility = Arc::new(Mutex::new(CompatibilityState::default()));
        let weak_compatibility = Arc::downgrade(&compatibility);
        let generations = CatalogGenerationOwner::with_retirement_observer(
            move |_runtime_id, _handle, generation: &ControlGeneration| {
                let Some(compatibility) = weak_compatibility.upgrade() else {
                    return;
                };
                let Ok(mut compatibility) = compatibility.lock() else {
                    return;
                };
                compatibility
                    .legacy_execution_index
                    .remove(&generation.legacy_execution_key);
                let installed_backends = compatibility
                    .installed_backends
                    .remove(&generation.legacy_execution_key)
                    .unwrap_or_default()
                    .into_iter()
                    .collect();
                compatibility
                    .ready_retires
                    .push(ConnectorControlRetirement {
                        key: generation.legacy_execution_key.clone(),
                        installed_backends,
                    });
            },
        );
        Self {
            user_groups: Arc::new(novarocks_access_control::NoUserGroups),
            access_control: Arc::new(novarocks_access_control_rules::DefaultSystemAccessControl),
            restrict_materialized_views: false,
            generations,
            lifecycle: Arc::new(Mutex::new(())),
            compatibility,
            role_factories: Arc::new(role_factories),
        }
    }

    /// Bind the ordered system policies to this host's published FE generations.
    /// The resolver clones the policy while the generation is pinned. No catalog
    /// lock or generation pin is held while a policy waits for its source.
    pub fn with_system_policies(
        mut self,
        policies: Vec<Arc<dyn novarocks_access_control::SystemAccessControl>>,
        restrict_materialized_views: bool,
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
        self.restrict_materialized_views = restrict_materialized_views;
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

    pub fn restrict_materialized_views(&self) -> bool {
        self.restrict_materialized_views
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

    pub fn register(&self, binding: ConnectorControlBinding) -> Result<(), ConnectorError> {
        self.register_generation(Arc::new(binding), None)
    }

    /// Publishes one complete, immutable FE role generation.  The generic SPI
    /// control binding and every connector read capability are installed together;
    /// a subsequent planning pin cannot pair one generation's generic
    /// control with another generation's encoder or request factory.
    pub fn register_role_binding(
        &self,
        role_binding: ConnectorControlRoleBinding,
    ) -> Result<(), ConnectorError> {
        let role_binding = Arc::new(role_binding);
        self.register_generation(role_binding.control_arc(), Some(role_binding))
    }

    /// Install the startup batch of prepared role bindings before the coordinator
    /// accepts catalog requests.
    pub fn install_static_role_bindings(
        &self,
        role_bindings: Vec<ConnectorControlRoleBinding>,
    ) -> Result<(), ConnectorError> {
        let mut legacy_keys = BTreeMap::new();
        let mut prepared = Vec::with_capacity(role_bindings.len());
        for role_binding in role_bindings {
            let role_binding = Arc::new(role_binding);
            let (generation, key) =
                prepare_control_generation(role_binding.control_arc(), Some(role_binding));
            if legacy_keys.insert(key, generation.runtime_id()).is_some() {
                return Err(invalid(
                    "connector legacy effect generation is already registered",
                ));
            }
            prepared.push(generation);
        }

        let _lifecycle = self.lock_lifecycle()?;
        let mut compatibility = self.lock_compatibility()?;
        if legacy_keys
            .keys()
            .any(|key| compatibility.legacy_execution_index.contains_key(key))
        {
            return Err(invalid(
                "connector legacy effect generation is already registered",
            ));
        }
        self.generations
            .install_static(&mut prepared)
            .map_err(map_generation_error)?;
        compatibility
            .legacy_execution_index
            .append(&mut legacy_keys);
        Ok(())
    }

    fn register_generation(
        &self,
        binding: Arc<ConnectorControlBinding>,
        role_binding: Option<Arc<ConnectorControlRoleBinding>>,
    ) -> Result<(), ConnectorError> {
        let _lifecycle = self.lock_lifecycle()?;
        let control_runtime_id = binding.control_runtime_id();
        let catalog_name = binding.descriptor().catalog_name.clone();
        match self.generations.acquire_current(&catalog_name) {
            Ok(current) => {
                if current.runtime_id() == control_runtime_id {
                    return Ok(());
                }
                drop(current);
                return Err(invalid(format!(
                    "connector control catalog `{}` already has an active generation",
                    catalog_name.as_str()
                )));
            }
            Err(CatalogGenerationError::NotFound) => {}
            Err(error) => return Err(map_generation_error(error)),
        }
        let mut compatibility = self.lock_compatibility()?;
        let (prepared, legacy_execution_key) = prepare_control_generation(binding, role_binding);
        if compatibility
            .legacy_execution_index
            .contains_key(&legacy_execution_key)
        {
            return Err(invalid(
                "connector legacy effect generation is already registered",
            ));
        }
        self.generations
            .publish(prepared)
            .map_err(map_generation_error)?;
        compatibility
            .legacy_execution_index
            .insert(legacy_execution_key, control_runtime_id);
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

    /// Prevents new planning immediately. Existing leases retain their exact
    /// effect owner until their final local release, after which the control
    /// generation is removed. BE catalog eviction is independently driven by
    /// the complete desired-state snapshot.
    pub fn retire_current(&self, catalog_name: &CatalogName) -> Result<(), ConnectorError> {
        let _lifecycle = self.lock_lifecycle()?;
        self.generations
            .retire(catalog_name)
            .map_err(map_generation_error)
    }

    /// Records compatibility evidence from the retired FE effect bridge. This
    /// data is not used to manage BE catalog lifetime.
    pub fn record_installed_backend(
        &self,
        key: &LocalConnectorBindingKey,
        endpoint: impl Into<String>,
    ) -> Result<(), ConnectorError> {
        let mut compatibility = self.lock_compatibility()?;
        compatibility.runtime_for_legacy_effect(key)?;
        compatibility
            .installed_backends
            .entry(key.clone())
            .or_default()
            .insert(endpoint.into());
        Ok(())
    }

    /// Returns compatibility retirement evidence. There is deliberately no
    /// production dispatch sink for it.
    pub fn take_ready_retires(&self) -> Result<Vec<ConnectorControlRetirement>, ConnectorError> {
        let mut compatibility = self.lock_compatibility()?;
        Ok(std::mem::take(&mut compatibility.ready_retires))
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
        let (write, connector_name, distribution, catalog_properties, legacy_key, runtime_id) = {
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
                control.legacy_execution_key.clone(),
                runtime_id,
            )
        };
        ConnectorWrite::new_with_execution_distribution(
            runtime_id,
            legacy_key,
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

    fn lock_compatibility(
        &self,
    ) -> Result<std::sync::MutexGuard<'_, CompatibilityState>, ConnectorError> {
        self.compatibility.lock().map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                "connector control compatibility lock poisoned",
            )
        })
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
        Ok(generation.runtime().legacy_execution_key.clone())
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

impl ConnectorControlRegistry for ConnectorControlHost {
    fn register(&self, binding: ConnectorControlBinding) -> Result<(), ConnectorError> {
        Self::register(self, binding)
    }

    fn retire_current(&self, catalog_name: &CatalogName) -> Result<(), ConnectorError> {
        Self::retire_current(self, catalog_name)
    }
}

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
) -> (
    PreparedCatalogGeneration<ControlGeneration>,
    LocalConnectorBindingKey,
) {
    let legacy_execution_key = LocalConnectorBindingKey {
        catalog_name: binding.descriptor().catalog_name.clone(),
        incarnation: binding.incarnation(),
    };
    let runtime_id = binding.control_runtime_id();
    let catalog_handle = binding.execution_catalog_handle().cloned();
    let generation = ControlGeneration {
        binding,
        role_binding,
        legacy_execution_key: legacy_execution_key.clone(),
    };
    let prepared = match catalog_handle {
        Some(catalog_handle) => {
            PreparedCatalogGeneration::new(runtime_id, catalog_handle, generation)
        }
        None => PreparedCatalogGeneration::without_execution_handle(
            runtime_id,
            legacy_execution_key.catalog_name.clone(),
            generation,
        ),
    };
    (prepared, legacy_execution_key)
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

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use super::*;
    use novarocks_connector_api::connector::{
        ConnectorBeginScanRequest, ConnectorExecutionDistribution, ConnectorListTablesRequest,
        ConnectorMetadata, ConnectorNamespaceRequest, ConnectorScan, ConnectorScanPlanning,
        ConnectorSplitPlanningRequest, ConnectorTableMetadata, ConnectorTableRequest,
    };
    use novarocks_connector_types::{
        CatalogConnectorBinding, ConnectorError, ConnectorName, ConnectorScanHandle,
        ConnectorTableHandle, LocalConnectorBinding, LocalConnectorBindingEpoch,
    };

    fn request_context() -> novarocks_connector_api::connector::ConnectorRequestContext {
        novarocks_connector_api::connector::ConnectorRequestContext::try_new(
            Instant::now() + Duration::from_secs(1),
            novarocks_resource_api::stop::StopSource::new().view(),
            16 * 1024 * 1024,
            64 * 1024 * 1024,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .expect("context")
    }

    struct TestControl {
        catalog_name: CatalogName,
        incarnation: LocalConnectorBindingEpoch,
    }

    impl ConnectorMetadata for TestControl {
        fn catalog_name(&self) -> &CatalogName {
            &self.catalog_name
        }

        fn namespace_exists(
            &self,
            _request: ConnectorNamespaceRequest,
        ) -> Result<bool, ConnectorError> {
            Err(unsupported())
        }

        fn table_exists(&self, _request: ConnectorTableRequest) -> Result<bool, ConnectorError> {
            Err(unsupported())
        }

        fn list_tables(
            &self,
            _request: ConnectorListTablesRequest,
        ) -> Result<Vec<novarocks_connector_types::ConnectorTableIdentity>, ConnectorError>
        {
            Err(unsupported())
        }

        fn load_table(
            &self,
            _request: ConnectorTableRequest,
            _creation: &mut novarocks_connector_api::connector::read_stack::ConnectorReadSchemaCreation<'_>,
        ) -> Result<
            ConnectorTableMetadata,
            novarocks_connector_types::PureConnectorCompileError<ConnectorError>,
        > {
            Err(novarocks_connector_types::PureConnectorCompileError::Connector(unsupported()))
        }
    }

    impl ConnectorScanPlanning for TestControl {
        fn catalog_name(&self) -> &CatalogName {
            &self.catalog_name
        }

        fn begin_scan(
            &self,
            _table: &ConnectorTableHandle,
            _request: ConnectorBeginScanRequest,
        ) -> Result<ConnectorScan, ConnectorError> {
            Err(unsupported())
        }

        fn plan_splits(
            &self,
            _scan: &ConnectorScanHandle,
            _request: ConnectorSplitPlanningRequest,
        ) -> Result<novarocks_connector_api::connector::ConnectorSplitPlanningResult, ConnectorError>
        {
            Err(unsupported())
        }
    }

    impl ConnectorExecutionDistribution for TestControl {
        fn declaration(
            &self,
            _context: &novarocks_connector_api::connector::ConnectorRequestContext,
        ) -> Result<LocalConnectorBinding, ConnectorError> {
            LocalConnectorBinding::try_new(
                novarocks_connector_types::ConnectorName::parse("iceberg")
                    .expect("valid static connector identity"),
                self.catalog_name.as_str(),
                self.incarnation.to_bytes(),
                "default",
            )
            .map_err(|error| {
                ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string())
            })
        }
    }

    fn binding(incarnation: u8) -> ConnectorControlBinding {
        test_control_binding_for(
            CatalogName::parse("catalog.analytics").expect("catalog name"),
            incarnation,
        )
    }

    /// A control binding for an arbitrary catalog name, so a factory fixture can
    /// answer whichever catalog name the request carries.
    pub(crate) fn test_control_binding_for(
        catalog_name: CatalogName,
        incarnation: u8,
    ) -> ConnectorControlBinding {
        let connector = Arc::new(TestControl {
            catalog_name,
            incarnation: LocalConnectorBindingEpoch::from_bytes([incarnation; 16]),
        });
        ConnectorControlBinding::try_new(
            CatalogConnectorBinding {
                connector_name: ConnectorName::parse("iceberg").expect("connector name"),
                catalog_name: connector.catalog_name.clone(),
            },
            connector.incarnation,
            novarocks_connector_types::testkit::connector_control_runtime_id(),
            connector.clone(),
            connector.clone(),
            connector,
            None,
        )
        .expect("control binding")
    }

    #[test]
    fn a_read_only_control_binding_refuses_distributed_writes() {
        let host = ConnectorControlHost::new();
        let control = binding(1);
        let catalog_name = control.descriptor().catalog_name.clone();
        host.register(control)
            .expect("register read-only generation");
        let planning_pin = host.acquire_current(&catalog_name).expect("planning pin");

        let typed_error = host
            .acquire_exact_write_stack(planning_pin.control_runtime_id())
            .expect_err("control binding has no distributed write capability");
        assert_eq!(typed_error.kind(), ConnectorErrorKind::Unsupported);
    }

    #[test]
    fn static_role_installation_is_atomic_at_the_control_host() {
        use novarocks_connector_api::connector::NormalizedCatalogProperties;
        use novarocks_connector_types::{CatalogProperties, CatalogVersion};

        let prepared = |catalog: &str, marker: u8| {
            let name = CatalogName::try_from_canonical(catalog).unwrap();
            let handle = CatalogHandle::new(name.clone(), CatalogVersion::from_bytes([marker; 32]));
            let properties = CatalogProperties::new(
                handle.clone(),
                ConnectorName::parse("iceberg").unwrap(),
                1,
                Vec::new(),
                Vec::new(),
            )
            .unwrap();
            let control = test_control_binding_for(name, marker)
                .with_catalog_properties(properties.clone())
                .unwrap();
            let binding = ConnectorControlRoleBinding::try_new(
                std::sync::Arc::new(novarocks_access_control_rules::AllowAll),
                NormalizedCatalogProperties::try_new(properties).unwrap(),
                Arc::new(control),
                None,
                None,
            )
            .unwrap();
            (handle, binding)
        };

        let host = ConnectorControlHost::new();
        let (existing, binding) = prepared("existing", 1);
        host.install_static_role_bindings(vec![binding]).unwrap();

        let (candidate, new_binding) = prepared("new", 2);
        let (_, replacement) = prepared("existing", 3);
        assert_eq!(
            host.install_static_role_bindings(vec![new_binding, replacement])
                .unwrap_err()
                .kind(),
            ConnectorErrorKind::InvalidRequest,
        );
        assert!(host.has_current_definition(&existing).unwrap());
        assert_eq!(
            host.has_current_definition(&candidate).unwrap_err().kind(),
            ConnectorErrorKind::NotFound,
        );

        let (_, binding) = prepared("new", 2);
        host.install_static_role_bindings(vec![binding]).unwrap();
        assert!(host.has_current_definition(&candidate).unwrap());
    }

    #[test]
    fn observing_current_binding_does_not_require_a_planning_pin() {
        let host = ConnectorControlHost::new();
        let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
        let binding = binding(7);
        let control_runtime_id = binding.control_runtime_id();
        host.register(binding).expect("register generation");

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
        host.retire_current(&catalog_name)
            .expect("retire unleased generation");
        assert!(
            host.acquire_current(&catalog_name).is_err(),
            "an observation must not keep a retiring generation live"
        );
    }

    #[test]
    fn retiring_generation_waits_for_planning_pin_before_remote_retire() {
        let host = ConnectorControlHost::new();
        let catalog_name = CatalogName::parse("catalog.analytics").expect("catalog name");
        host.register(binding(7)).expect("register old generation");
        let lease = host.acquire_current(&catalog_name).expect("planning pin");
        let old_key = LocalConnectorBindingKey {
            catalog_name: catalog_name.clone(),
            incarnation: LocalConnectorBindingEpoch::from_bytes([7; 16]),
        };
        host.record_installed_backend(&old_key, "be-1")
            .expect("record ensure ack");
        host.retire_current(&catalog_name)
            .expect("retire old generation");
        assert!(host.take_ready_retires().expect("retire queue").is_empty());

        host.register(binding(8))
            .expect("register replacement generation");
        assert_eq!(lease.binding().incarnation().to_bytes(), [7; 16]);
        drop(lease);

        let ready = host.take_ready_retires().expect("retire queue");
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].key, old_key);
        assert_eq!(ready[0].installed_backends, vec![String::from("be-1")]);
        assert_eq!(
            host.acquire_current(&catalog_name)
                .expect("replacement planning pin")
                .binding()
                .incarnation()
                .to_bytes(),
            [8; 16]
        );
    }

    #[test]
    fn planning_pin_keeps_the_original_generation_after_replacement() {
        let host = ConnectorControlHost::new();
        let first = binding(1);
        let selected_catalog_name = first.descriptor().catalog_name.clone();
        let first_incarnation = first.incarnation();
        host.register(first).expect("register first generation");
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

        host.retire_current(&selected_catalog_name)
            .expect("retire first generation");
        host.register(test_control_binding_for(selected_catalog_name.clone(), 2))
            .expect("register replacement generation");
        assert_eq!(pin.binding().incarnation(), first_incarnation);
        drop(pin);

        assert_ne!(
            host.acquire_current(&selected_catalog_name)
                .expect("acquire replacement")
                .binding()
                .incarnation(),
            first_incarnation
        );
    }

    fn unsupported() -> ConnectorError {
        ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "test-only control capability",
        )
    }
}
