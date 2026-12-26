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

use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_connector_api::connector::{
    DevMemoryCatalogDefinition, DevMemoryCatalogDefinitionError,
    canonical_dev_memory_catalog_properties,
};
use novarocks_connector_types::{
    CatalogHandle, CatalogProperties, CatalogProperty, CatalogVersion,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{
    CatalogDesiredStateEntry, CatalogLogicalConfig, CatalogSourceEntryIdentity, projection_error,
};
use crate::{CatalogApplicationError, CatalogApplicationErrorKind};

const DEV_MEMORY_VERSION_DOMAIN: &[u8] = b"novarocks/coordinator/catalog/dev-memory-definition/v1";

/// The exact desired entry and its immutable execution definition.
#[derive(Debug)]
pub struct PreparedDevMemoryCatalog {
    desired: CatalogDesiredStateEntry,
    definition: DevMemoryCatalogDefinition,
}

impl PreparedDevMemoryCatalog {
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

/// Freezes private candidates for this coordinator. Only the control host
/// stores published development catalogs.
pub struct DevMemoryCatalogSource {
    coordinator: CoordinatorProcessId,
}

impl DevMemoryCatalogSource {
    pub fn new(coordinator: CoordinatorProcessId) -> Self {
        Self { coordinator }
    }

    /// Admit and freeze the definition before any connector action.
    /// No readers can observe a prepared candidate.
    pub fn prepare_create(
        &self,
        config: CatalogLogicalConfig,
    ) -> Result<PreparedDevMemoryCatalog, CatalogApplicationError> {
        if !config.credential_bindings().is_empty() {
            return Err(definition_error(
                DevMemoryCatalogDefinitionError::CredentialBindings,
            ));
        }
        let canonical = canonical_dev_memory_catalog_properties(
            config.connector_name(),
            config
                .non_secret_properties()
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str())),
        )
        .map_err(definition_error)?;
        let config = CatalogLogicalConfig::try_new(
            config.catalog_name,
            config.connector_name,
            config.display_name,
            canonical,
            Vec::new(),
            config.config_format_version,
        )?;
        let creation = CatalogSourceEntryIdentity::new(Uuid::now_v7());
        let version = version(self.coordinator, creation, &config)?;
        let handle = CatalogHandle::new(config.catalog_name().clone(), version);
        let properties = config
            .non_secret_properties()
            .iter()
            .map(|(key, value)| CatalogProperty::new(key, value))
            .collect::<Result<Vec<_>, _>>()
            .and_then(|properties| {
                CatalogProperties::new(
                    handle.clone(),
                    config.connector_name().clone(),
                    u32::from(config.config_format_version()),
                    properties,
                    Vec::new(),
                )
            })
            .map_err(|error| projection_error(&config, error))?;
        let definition =
            DevMemoryCatalogDefinition::try_new(&handle, properties).map_err(definition_error)?;
        Ok(PreparedDevMemoryCatalog {
            desired: CatalogDesiredStateEntry {
                development_version: Some(version),
                ..CatalogDesiredStateEntry::new(creation, config)
            },
            definition,
        })
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_connector_types::{CatalogName, ConnectorName};

    fn config(name: &str) -> CatalogLogicalConfig {
        CatalogLogicalConfig::try_new(
            CatalogName::parse(name).unwrap(),
            ConnectorName::parse("iceberg").unwrap(),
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

    #[test]
    fn each_candidate_gets_its_own_identity() {
        let source =
            DevMemoryCatalogSource::new(novarocks_cluster_types::testkit::coordinator_process_id());
        let first = source.prepare_create(config("lake")).unwrap();
        let next = source.prepare_create(config("lake")).unwrap();
        assert_ne!(first.desired().identity(), next.desired().identity());
        assert_ne!(first.properties().handle(), next.properties().handle());
    }

    #[test]
    fn rejects_deployment_references_before_publishing() {
        let source =
            DevMemoryCatalogSource::new(novarocks_cluster_types::testkit::coordinator_process_id());
        let catalog = CatalogLogicalConfig::try_new(
            CatalogName::parse("lake").unwrap(),
            ConnectorName::parse("iceberg").unwrap(),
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
    }

    #[test]
    fn prepares_only_the_canonical_no_auth_definition() {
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
                    CatalogName::parse("lake").unwrap(),
                    ConnectorName::parse("iceberg").unwrap(),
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

        let entry = prepare(Vec::new()).unwrap();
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
