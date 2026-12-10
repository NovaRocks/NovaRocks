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

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::{Arc, Mutex};

use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_spi::connector::{
    CatalogHandle, CatalogProperties, CatalogProperty, CatalogVersion, ConnectorInstanceId,
    DevMemoryCatalogDefinition, DevMemoryCatalogDefinitionError,
    canonical_dev_memory_catalog_properties,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    CatalogDesiredStateEntry, CatalogLogicalConfig, CatalogSourceEntryIdentity, projection_error,
};
use crate::{CatalogApplicationError, CatalogApplicationErrorKind, validate_catalog_create_name};

const DEV_MEMORY_VERSION_DOMAIN: &[u8] = b"novarocks/coordinator/catalog/dev-memory-definition/v1";

/// The exact desired entry and its immutable execution definition.
#[derive(Debug)]
pub struct DevMemoryCatalogEntry {
    desired: CatalogDesiredStateEntry,
    definition: DevMemoryCatalogDefinition,
}

impl DevMemoryCatalogEntry {
    pub const fn desired(&self) -> &CatalogDesiredStateEntry {
        &self.desired
    }

    pub const fn properties(&self) -> &CatalogProperties {
        self.definition.properties()
    }

    pub const fn definition(&self) -> &DevMemoryCatalogDefinition {
        &self.definition
    }
}

/// One unpublished CREATE candidate. A caller may validate the provider
/// configuration before consuming this value to publish the new entry.
#[derive(Debug)]
pub struct PreparedDevMemoryCatalog {
    coordinator: CoordinatorProcessId,
    entry: DevMemoryCatalogEntry,
}

impl PreparedDevMemoryCatalog {
    pub const fn entry(&self) -> &DevMemoryCatalogEntry {
        &self.entry
    }
}

/// The process-local desired authority used by development dynamic catalogs.
/// Construction always starts empty and takes no StateStore repository.
pub struct DevMemoryCatalogSource {
    coordinator: CoordinatorProcessId,
    entries: Mutex<BTreeMap<ConnectorInstanceId, Arc<DevMemoryCatalogEntry>>>,
}

impl DevMemoryCatalogSource {
    pub fn new(coordinator: CoordinatorProcessId) -> Self {
        Self {
            coordinator,
            entries: Mutex::new(BTreeMap::new()),
        }
    }

    /// Admit and freeze the definition before any provider action.
    /// No readers can observe a prepared candidate.
    pub fn prepare_create(
        &self,
        config: CatalogLogicalConfig,
    ) -> Result<PreparedDevMemoryCatalog, CatalogApplicationError> {
        validate_catalog_create_name(config.instance_id())?;
        if !config.credential_bindings().is_empty() {
            return Err(definition_error(
                DevMemoryCatalogDefinitionError::CredentialBindings,
            ));
        }
        let canonical = canonical_dev_memory_catalog_properties(
            config.provider_id(),
            config
                .durable_properties()
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        )
        .map_err(definition_error)?;
        let config = CatalogLogicalConfig::try_new(
            config.instance_id,
            config.provider_id,
            config.display_name,
            canonical,
            Vec::new(),
            config.config_format_version,
        )?;
        let creation = CatalogSourceEntryIdentity::new(Uuid::now_v7());
        let version = version(self.coordinator, creation, &config)?;
        let handle = CatalogHandle::new(config.instance_id().clone(), version);
        let properties = config
            .durable_properties()
            .iter()
            .map(|(key, value)| CatalogProperty::new(key, value))
            .collect::<Result<Vec<_>, _>>()
            .and_then(|properties| {
                CatalogProperties::new(
                    handle.clone(),
                    config.provider_id().clone(),
                    u32::from(config.config_format_version()),
                    properties,
                    Vec::new(),
                )
            })
            .map_err(|error| projection_error(&config, error))?;
        let definition =
            DevMemoryCatalogDefinition::try_new(&handle, properties).map_err(definition_error)?;
        Ok(PreparedDevMemoryCatalog {
            coordinator: self.coordinator,
            entry: DevMemoryCatalogEntry {
                desired: CatalogDesiredStateEntry {
                    development_version: Some(version),
                    ..CatalogDesiredStateEntry::new(creation, config)
                },
                definition,
            },
        })
    }

    pub fn publish(
        &self,
        prepared: PreparedDevMemoryCatalog,
    ) -> Result<Arc<DevMemoryCatalogEntry>, CatalogApplicationError> {
        if prepared.coordinator != self.coordinator {
            return Err(CatalogApplicationError::new(
                CatalogApplicationErrorKind::Conflict,
                "catalog CREATE candidate belongs to a different coordinator incarnation",
            ));
        }
        let entry = Arc::new(prepared.entry);
        let mut entries = self.entries.lock().map_err(|_| poisoned())?;
        match entries.entry(entry.properties().handle().catalog_name().clone()) {
            Entry::Vacant(slot) => {
                slot.insert(Arc::clone(&entry));
                Ok(entry)
            }
            Entry::Occupied(_) => Err(CatalogApplicationError::new(
                CatalogApplicationErrorKind::AlreadyExists,
                "development dynamic catalog already exists",
            )),
        }
    }

    pub fn locate(
        &self,
        name: &ConnectorInstanceId,
    ) -> Result<Option<Arc<DevMemoryCatalogEntry>>, CatalogApplicationError> {
        let entries = self.entries.lock().map_err(|_| poisoned())?;
        Ok(entries.get(name).cloned())
    }

    /// Observe a whole point-in-time set in name order for reconciliation.
    pub fn snapshot(&self) -> Result<Vec<Arc<DevMemoryCatalogEntry>>, CatalogApplicationError> {
        let entries = self.entries.lock().map_err(|_| poisoned())?;
        Ok(entries.values().cloned().collect())
    }

    /// Remove only the version observed before the MV reference check.
    /// The reference check runs outside this authority's lock.
    pub fn remove_exact(&self, expected: &CatalogHandle) -> Result<(), CatalogApplicationError> {
        self.remove_exact_with(expected, || ())
    }

    pub(crate) fn with_current<T>(
        &self,
        expected: &CatalogHandle,
        action: impl FnOnce() -> T,
    ) -> Result<T, CatalogApplicationError> {
        let entries = self.entries.lock().map_err(|_| poisoned())?;
        if entries
            .get(expected.catalog_name())
            .is_some_and(|entry| entry.properties().handle() == expected)
        {
            return Ok(action());
        }
        Err(changed())
    }

    pub(crate) fn remove_exact_with<T>(
        &self,
        expected: &CatalogHandle,
        retire: impl FnOnce() -> T,
    ) -> Result<T, CatalogApplicationError> {
        let mut entries = self.entries.lock().map_err(|_| poisoned())?;
        if let Entry::Occupied(slot) = entries.entry(expected.catalog_name().clone())
            && slot.get().properties().handle() == expected
        {
            slot.remove();
            return Ok(retire());
        }
        Err(changed())
    }
}

fn changed() -> CatalogApplicationError {
    CatalogApplicationError::new(
        CatalogApplicationErrorKind::Conflict,
        "development dynamic catalog is no longer the observed version",
    )
}

fn definition_error(error: DevMemoryCatalogDefinitionError) -> CatalogApplicationError {
    CatalogApplicationError::new(
        CatalogApplicationErrorKind::InvalidRequest,
        error.to_string(),
    )
}

fn version(
    coordinator: CoordinatorProcessId,
    creation: CatalogSourceEntryIdentity,
    config: &CatalogLogicalConfig,
) -> Result<CatalogVersion, CatalogApplicationError> {
    let mut hasher = Sha256::new();
    hasher.update(DEV_MEMORY_VERSION_DOMAIN);
    hasher.update(coordinator.to_bytes());
    hasher.update(creation.as_uuid().as_bytes());
    config.update_digest(&mut hasher)?;
    Ok(CatalogVersion::from_bytes(hasher.finalize().into()))
}

fn poisoned() -> CatalogApplicationError {
    CatalogApplicationError::new(
        CatalogApplicationErrorKind::Internal,
        "development dynamic catalog source lock is poisoned",
    )
}

#[cfg(test)]
mod tests {
    use novarocks_spi::connector::{ConnectorControlRuntimeId, ConnectorProviderId};

    use super::*;
    use crate::{CatalogGenerationError, CatalogGenerationOwner, PreparedCatalogGeneration};

    fn config(name: &str) -> CatalogLogicalConfig {
        CatalogLogicalConfig::try_new(
            ConnectorInstanceId::parse(name).unwrap(),
            ConnectorProviderId::parse("iceberg").unwrap(),
            name,
            vec![
                ("iceberg.catalog.type".into(), "rest".into()),
                ("uri".into(), "http://127.0.0.1:8181".into()),
                (
                    "iceberg.catalog.warehouse".into(),
                    "file:///warehouse".into(),
                ),
            ],
            Vec::new(),
            1,
        )
        .unwrap()
    }

    fn create(
        source: &DevMemoryCatalogSource,
        config: CatalogLogicalConfig,
    ) -> Arc<DevMemoryCatalogEntry> {
        let prepared = source.prepare_create(config).unwrap();
        source.publish(prepared).unwrap()
    }

    #[test]
    fn preparing_has_no_effect_and_publication_does_not_overwrite() {
        let source =
            DevMemoryCatalogSource::new(novarocks_cluster_types::testkit::coordinator_process_id());
        let catalog = config("iceberg-local");
        let first = source.prepare_create(catalog.clone()).unwrap();
        let concurrent = source.prepare_create(catalog.clone()).unwrap();
        assert!(source.snapshot().unwrap().is_empty());
        let published = source.publish(first).unwrap();
        let error = source.publish(concurrent).unwrap_err();
        assert_eq!(error.kind(), CatalogApplicationErrorKind::AlreadyExists);
        assert!(Arc::ptr_eq(
            &source.locate(catalog.instance_id()).unwrap().unwrap(),
            &published
        ));
    }

    #[test]
    fn drop_with_an_old_observation_preserves_same_name_recreation() {
        let source =
            DevMemoryCatalogSource::new(novarocks_cluster_types::testkit::coordinator_process_id());
        let catalog = config("iceberg-local");
        let old = create(&source, catalog.clone());
        let observed_before_ref_check = source.locate(catalog.instance_id()).unwrap().unwrap();
        source.remove_exact(old.properties().handle()).unwrap();
        let new = create(&source, catalog.clone());
        assert_ne!(old.properties().handle(), new.properties().handle());
        let error = source
            .remove_exact(observed_before_ref_check.properties().handle())
            .unwrap_err();
        assert_eq!(error.kind(), CatalogApplicationErrorKind::Conflict);
        assert!(Arc::ptr_eq(
            &source.locate(catalog.instance_id()).unwrap().unwrap(),
            &new
        ));
        assert_eq!(observed_before_ref_check.desired().config(), &catalog);
    }

    #[test]
    fn same_name_recreation_keeps_the_original_runtime_pin() {
        let source =
            DevMemoryCatalogSource::new(novarocks_cluster_types::testkit::coordinator_process_id());
        let catalog = config("iceberg-local");
        let name = catalog.instance_id();
        let generations = CatalogGenerationOwner::new();
        let old = create(&source, catalog.clone());
        let old_handle = old.properties().handle();
        generations
            .publish(PreparedCatalogGeneration::new(
                ConnectorControlRuntimeId::new(),
                old_handle.clone(),
                "old runtime",
            ))
            .unwrap();
        let old_query = generations.acquire_current(name).unwrap();

        source.remove_exact(old_handle).unwrap();
        let new = create(&source, catalog.clone());
        let new_handle = new.properties().handle();
        generations
            .publish(PreparedCatalogGeneration::new(
                ConnectorControlRuntimeId::new(),
                new_handle.clone(),
                "new runtime",
            ))
            .unwrap();
        assert_eq!(
            generations.retire_exact(old_handle),
            Err(CatalogGenerationError::NotFound)
        );
        let new_query = generations.acquire_current(name).unwrap();
        assert_eq!(old_query.handle(), Some(old_handle));
        assert_eq!(old_query.runtime(), &"old runtime");
        assert_eq!(new_query.handle(), Some(new_handle));
        assert_eq!(new_query.runtime(), &"new runtime");
        assert_eq!(generations.retained_generation_count().unwrap(), 2);
        drop(old_query);
        assert_eq!(
            generations.retained_handles().unwrap().as_slice(),
            std::slice::from_ref(new_handle)
        );
        source.remove_exact(new_handle).unwrap();
        generations.retire_exact(new_handle).unwrap();
        assert!(matches!(
            generations.acquire_current(name),
            Err(CatalogGenerationError::NotFound)
        ));
        assert_eq!(new_query.runtime(), &"new runtime");
    }

    #[test]
    fn new_coordinator_starts_empty_and_cannot_publish_an_old_candidate() {
        let first_process = novarocks_cluster_types::testkit::coordinator_process_id();
        let second_process = novarocks_cluster_types::testkit::coordinator_process_id();
        let config = config("iceberg-local");
        let first = DevMemoryCatalogSource::new(first_process);
        let previous = create(&first, config.clone());
        let stale = first.prepare_create(config.clone()).unwrap();
        let next = DevMemoryCatalogSource::new(second_process);
        assert!(next.snapshot().unwrap().is_empty());
        assert_eq!(
            next.publish(stale).unwrap_err().kind(),
            CatalogApplicationErrorKind::Conflict
        );
        let recreated = create(&next, config.clone());
        assert_ne!(
            previous.properties().handle(),
            recreated.properties().handle()
        );
        let creation = previous.desired().identity();
        assert_ne!(
            version(first_process, creation, &config).unwrap(),
            version(second_process, creation, &config).unwrap(),
        );
    }

    #[test]
    fn rejects_deployment_references_before_publishing() {
        let source =
            DevMemoryCatalogSource::new(novarocks_cluster_types::testkit::coordinator_process_id());
        let catalog = CatalogLogicalConfig::try_new(
            ConnectorInstanceId::parse("lake").unwrap(),
            ConnectorProviderId::parse("iceberg").unwrap(),
            "lake",
            vec![("warehouse".into(), "${ENV:WAREHOUSE}".into())],
            Vec::new(),
            1,
        )
        .unwrap();
        assert_eq!(
            source.prepare_create(catalog).unwrap_err().kind(),
            CatalogApplicationErrorKind::InvalidRequest,
        );
        assert!(source.snapshot().unwrap().is_empty());
    }

    #[test]
    fn publishes_only_the_canonical_no_auth_definition() {
        let source =
            DevMemoryCatalogSource::new(novarocks_cluster_types::testkit::coordinator_process_id());
        let prepare = |mut properties: Vec<(String, String)>| {
            properties.extend([
                ("iceberg.catalog.type".into(), "REST".into()),
                (
                    "iceberg.rest-catalog.uri".into(),
                    "http://private-rest:8181".into(),
                ),
                ("warehouse".into(), "file:///isolated-w6".into()),
            ]);
            source.prepare_create(
                CatalogLogicalConfig::try_new(
                    ConnectorInstanceId::parse("lake").unwrap(),
                    ConnectorProviderId::parse("iceberg").unwrap(),
                    "lake",
                    properties,
                    Vec::new(),
                    1,
                )
                .unwrap(),
            )
        };
        let error = prepare(vec![(
            "iceberg.rest-catalog.security".into(),
            "NONE".into(),
        )])
        .unwrap_err();
        assert_eq!(error.kind(), CatalogApplicationErrorKind::InvalidRequest);
        assert!(source.snapshot().unwrap().is_empty());

        let entry = source.publish(prepare(Vec::new()).unwrap()).unwrap();
        assert_eq!(
            entry
                .properties()
                .execution_properties()
                .iter()
                .map(|property| (property.key(), property.value()))
                .collect::<Vec<_>>(),
            [
                ("iceberg.catalog.type", "rest"),
                ("iceberg.catalog.warehouse", "file:///isolated-w6"),
                ("uri", "http://private-rest:8181"),
            ]
        );
        assert_eq!(
            DevMemoryCatalogDefinition::try_new(
                entry.properties().handle(),
                entry.properties().clone(),
            )
            .as_ref()
            .unwrap(),
            entry.definition(),
        );
    }
}
