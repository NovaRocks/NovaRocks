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

//! Immutable catalog identity and materialization inputs.
//!
//! These values deliberately describe catalog content, not a Coordinator process
//! generation, query attempt, or operation owner.  FE derives a version from
//! durable desired state; BE compares the validated value exactly and never
//! recomputes it from provider configuration.

use std::sync::Arc;

use uuid::Uuid;

mod dev_memory;

pub use dev_memory::{
    DevMemoryCatalogDefinition, DevMemoryCatalogDefinitionError,
    canonical_dev_memory_catalog_properties,
};
pub use novarocks_connector_contract::{CATALOG_VERSION_BYTES, CatalogHandle, CatalogVersion};

use super::{
    CatalogCredentialBinding, CatalogCredentialPurpose, ConnectorError, ConnectorErrorKind,
    ConnectorProviderId, canonicalize_catalog_credential_bindings,
};
pub const MAX_CATALOGS_PER_QUERY: usize = 256;
pub const MAX_CATALOG_SET_BYTES: usize = 1024 * 1024;
/// A periodic prune is a cluster reachability snapshot, rather than one
/// query's dependency set, so it has a separately bounded larger envelope.
pub const MAX_REACHABLE_CATALOGS_PER_PRUNE: usize = 65_536;
pub const MAX_PRUNE_CATALOG_SET_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_CATALOG_PROPERTIES: usize = 128;
pub const MAX_CATALOG_PROPERTY_KEY_BYTES: usize = 256;
pub const MAX_CATALOG_PROPERTY_VALUE_BYTES: usize = 4 * 1024;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CatalogProperty {
    key: Arc<str>,
    value: Arc<str>,
}

impl CatalogProperty {
    pub fn new(key: impl AsRef<str>, value: impl AsRef<str>) -> Result<Self, ConnectorError> {
        let key = key.as_ref();
        if !is_property_key(key) || is_sensitive_property_key(key) {
            return Err(invalid("catalog property key"));
        }
        let value = value.as_ref();
        if value.is_empty() || value.len() > MAX_CATALOG_PROPERTY_VALUE_BYTES {
            return Err(invalid("catalog property value"));
        }
        Ok(Self {
            key: Arc::from(key),
            value: Arc::from(value),
        })
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn value(&self) -> &str {
        &self.value
    }
}

/// Bounded, credential-free input used to materialize one BE-local runtime.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogProperties {
    handle: CatalogHandle,
    provider_id: ConnectorProviderId,
    config_format_version: u32,
    execution_properties: Vec<CatalogProperty>,
    credential_bindings: Vec<CatalogCredentialBinding>,
}

impl CatalogProperties {
    pub fn new(
        handle: CatalogHandle,
        provider_id: ConnectorProviderId,
        config_format_version: u32,
        mut execution_properties: Vec<CatalogProperty>,
        credential_bindings: Vec<CatalogCredentialBinding>,
    ) -> Result<Self, ConnectorError> {
        if config_format_version == 0 {
            return Err(invalid("catalog config format version"));
        }
        if execution_properties.len() > MAX_CATALOG_PROPERTIES {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "catalog properties exceed configured bounds",
            ));
        }
        execution_properties.sort_by(|left, right| left.key.cmp(&right.key));
        if execution_properties
            .windows(2)
            .any(|pair| pair[0].key == pair[1].key)
        {
            return Err(invalid("duplicate catalog property key"));
        }
        let credential_bindings = canonicalize_catalog_credential_bindings(credential_bindings)?;
        Ok(Self {
            handle,
            provider_id,
            config_format_version,
            execution_properties,
            credential_bindings,
        })
    }

    pub const fn handle(&self) -> &CatalogHandle {
        &self.handle
    }

    pub const fn provider_id(&self) -> &ConnectorProviderId {
        &self.provider_id
    }

    pub const fn config_format_version(&self) -> u32 {
        self.config_format_version
    }

    pub fn execution_properties(&self) -> &[CatalogProperty] {
        &self.execution_properties
    }

    pub fn credential_bindings(&self) -> &[CatalogCredentialBinding] {
        &self.credential_bindings
    }

    /// Project one catalog generation onto the BE execution boundary.
    ///
    /// The handle and non-secret provider properties stay exact. FE-only
    /// catalog-control and metadata principals never cross the process
    /// boundary.
    ///
    /// Two declarations do cross, and they are different things: the data
    /// binding says how storage is accessed, and the vending binding names the
    /// execution node's own catalog identity, which it exchanges for storage
    /// credentials (CAD-1 D1). Dropping the second here would leave a node that
    /// was configured to acquire unable to find out that it should.
    pub fn backend_execution_projection(&self) -> Result<Self, ConnectorError> {
        let credential_bindings = self
            .credential_bindings
            .iter()
            .filter(|binding| {
                matches!(
                    binding.purpose(),
                    CatalogCredentialPurpose::ObjectStoreData
                        | CatalogCredentialPurpose::DataCredentialVending
                )
            })
            .cloned()
            .collect();
        Self::new(
            self.handle.clone(),
            self.provider_id.clone(),
            self.config_format_version,
            self.execution_properties.clone(),
            credential_bindings,
        )
    }
}

/// The process-local identity of an FE control runtime.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct ConnectorControlRuntimeId(Uuid);

impl ConnectorControlRuntimeId {
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(Uuid::from_bytes(bytes))
    }

    pub const fn to_bytes(self) -> [u8; 16] {
        *self.0.as_bytes()
    }
}

impl Default for ConnectorControlRuntimeId {
    fn default() -> Self {
        Self::new()
    }
}

fn is_property_key(value: &str) -> bool {
    value.len() <= MAX_CATALOG_PROPERTY_KEY_BYTES
        && !value.is_empty()
        && value.as_bytes()[0].is_ascii_lowercase()
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'.' | b'-')
        })
}

fn is_sensitive_property_key(value: &str) -> bool {
    ["secret", "password", "token", "credential", "access_key"]
        .iter()
        .any(|marker| value.contains(marker))
}

fn invalid(subject: &str) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        format!("invalid {subject}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_local_backend_projection_preserves_only_the_data_reference() {
        use crate::connector::NodeLocalCredentialReference;
        let data = CatalogCredentialBinding::try_new(
            CatalogCredentialPurpose::ObjectStoreData,
            CredentialConsumerRole::Worker,
            CatalogCredentialMode::NodeLocal(
                NodeLocalCredentialReference::try_new("worker-source", "blue").unwrap(),
            ),
        )
        .unwrap();
        let metadata = CatalogCredentialBinding::try_new(
            CatalogCredentialPurpose::ObjectStoreMetadata,
            CredentialConsumerRole::Coordinator,
            CatalogCredentialMode::NodeLocal(
                NodeLocalCredentialReference::try_new("coordinator-source", "blue").unwrap(),
            ),
        )
        .unwrap();
        let catalog = CatalogProperties::new(
            handle(1),
            ConnectorProviderId::parse("iceberg").unwrap(),
            3,
            vec![],
            vec![data.clone(), metadata],
        )
        .unwrap();
        let execution = catalog.backend_execution_projection().unwrap();
        assert_eq!(execution.credential_bindings(), &[data]);
        assert_eq!(execution.handle(), catalog.handle());
    }

    use crate::connector::{
        CatalogCredentialMode, ConnectorInstanceId, CredentialConsumerRole,
        StaticCredentialReference,
    };

    fn handle(version: u8) -> CatalogHandle {
        CatalogHandle::new(
            ConnectorInstanceId::try_from_canonical("catalog").unwrap(),
            CatalogVersion::from_bytes([version; CATALOG_VERSION_BYTES]),
        )
    }

    #[test]
    fn catalog_handle_is_name_and_content_version() {
        assert_eq!(handle(1), handle(1));
        assert_ne!(handle(1), handle(2));
        assert_eq!(handle(1).version().short_hex(), "0101010101010101");
    }

    #[test]
    fn properties_sort_and_reject_duplicate_or_secret_keys() {
        let properties = CatalogProperties::new(
            handle(1),
            ConnectorProviderId::parse("iceberg").unwrap(),
            1,
            vec![
                CatalogProperty::new("warehouse", "s3://warehouse").unwrap(),
                CatalogProperty::new("catalog_uri", "http://catalog").unwrap(),
            ],
            vec![],
        )
        .unwrap();
        assert_eq!(properties.execution_properties()[0].key(), "catalog_uri");
        assert!(CatalogProperty::new("password", "leak").is_err());
        assert!(
            CatalogProperties::new(
                handle(1),
                ConnectorProviderId::parse("iceberg").unwrap(),
                1,
                vec![
                    CatalogProperty::new("warehouse", "one").unwrap(),
                    CatalogProperty::new("warehouse", "two").unwrap(),
                ],
                vec![],
            )
            .is_err()
        );
    }

    #[test]
    fn backend_projection_keeps_the_two_declarations_an_execution_node_acts_on() {
        let static_binding = |purpose, role, name| {
            CatalogCredentialBinding::try_new(
                purpose,
                role,
                CatalogCredentialMode::Static(
                    StaticCredentialReference::try_new(name, "blue").unwrap(),
                ),
            )
            .unwrap()
        };
        let properties = CatalogProperties::new(
            handle(9),
            ConnectorProviderId::parse("iceberg").unwrap(),
            3,
            vec![CatalogProperty::new("warehouse", "s3://warehouse").unwrap()],
            vec![
                static_binding(
                    CatalogCredentialPurpose::CatalogControl,
                    CredentialConsumerRole::Coordinator,
                    "rest-control",
                ),
                static_binding(
                    CatalogCredentialPurpose::ObjectStoreMetadata,
                    CredentialConsumerRole::Coordinator,
                    "warehouse-metadata",
                ),
                static_binding(
                    CatalogCredentialPurpose::ObjectStoreData,
                    CredentialConsumerRole::Worker,
                    "warehouse-data",
                ),
                static_binding(
                    CatalogCredentialPurpose::DataCredentialVending,
                    CredentialConsumerRole::Worker,
                    "warehouse-executor",
                ),
            ],
        )
        .unwrap();

        let projection = properties.backend_execution_projection().unwrap();
        assert_eq!(projection.handle(), properties.handle());
        assert_eq!(projection.provider_id(), properties.provider_id());
        assert_eq!(
            projection.config_format_version(),
            properties.config_format_version()
        );
        assert_eq!(
            projection.execution_properties(),
            properties.execution_properties()
        );
        // The data binding and the vending binding both cross; the two
        // coordinator principals do not. An execution node configured to acquire
        // for itself cannot discover that it should if the vending binding is
        // filtered out here (CAD-1 D1).
        let projected = projection
            .credential_bindings()
            .iter()
            .map(|binding| (binding.purpose(), binding.consumer_role()))
            .collect::<Vec<_>>();
        assert_eq!(
            projected,
            vec![
                (
                    CatalogCredentialPurpose::ObjectStoreData,
                    CredentialConsumerRole::Worker
                ),
                (
                    CatalogCredentialPurpose::DataCredentialVending,
                    CredentialConsumerRole::Worker
                ),
            ]
        );
    }

    #[test]
    fn control_runtime_identity_is_not_catalog_version() {
        let control = ConnectorControlRuntimeId::from_bytes([7; 16]);
        assert_eq!(control.to_bytes(), [7; 16]);
        assert_ne!(
            handle(7).version().as_bytes().len(),
            control.to_bytes().len()
        );
    }
}
