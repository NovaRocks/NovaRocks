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

// Design: ADR-0125 (docs/adr/ADR-0125-query-leased-catalog-runtime-and-provider-binding-evidence.md)
use std::sync::Arc;

use super::{
    CatalogName, ConnectorError, ConnectorErrorKind, ConnectorName, LocalConnectorBindingEpoch,
};

const MAX_LOCAL_BINDING_BYTES: usize = 256;

/// Immutable connector-private identity used to fence FE effects and late
/// materialization. It is not a BE execution identity and never crosses the
/// fragment or terminal-report wire contracts.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct LocalConnectorBindingKey {
    pub catalog_name: CatalogName,
    pub incarnation: LocalConnectorBindingEpoch,
}

impl LocalConnectorBindingKey {
    pub fn catalog_name(&self) -> &str {
        self.catalog_name.as_str()
    }

    pub fn incarnation(&self) -> [u8; 16] {
        self.incarnation.to_bytes()
    }
}

/// A validated connector binding admitted by connector control. The connector
/// identity is open; only its installed connector may interpret `local_binding`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LocalConnectorBinding {
    binding_key: LocalConnectorBindingKey,
    connector_name: ConnectorName,
    local_binding: Arc<str>,
}

impl LocalConnectorBinding {
    pub fn try_new(
        connector_name: ConnectorName,
        catalog_name: impl AsRef<str>,
        incarnation: [u8; 16],
        local_binding: impl AsRef<str>,
    ) -> Result<Self, ConnectorError> {
        Ok(Self {
            binding_key: LocalConnectorBindingKey {
                catalog_name: CatalogName::try_from_canonical(catalog_name.as_ref())?,
                incarnation: LocalConnectorBindingEpoch::from_bytes(incarnation),
            },
            connector_name,
            local_binding: bounded_binding(local_binding.as_ref())?,
        })
    }

    pub fn binding_key(&self) -> &LocalConnectorBindingKey {
        &self.binding_key
    }

    pub const fn connector_name(&self) -> &ConnectorName {
        &self.connector_name
    }

    pub fn local_binding(&self) -> &str {
        &self.local_binding
    }
}

impl From<&LocalConnectorBinding> for LocalConnectorBindingKey {
    fn from(binding: &LocalConnectorBinding) -> Self {
        binding.binding_key.clone()
    }
}

fn bounded_binding(value: &str) -> Result<Arc<str>, ConnectorError> {
    if value.is_empty() || value.len() > MAX_LOCAL_BINDING_BYTES || !value.is_ascii() {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "connector local binding must be non-empty bounded ASCII",
        ));
    }
    Ok(Arc::from(value))
}

#[cfg(test)]
mod tests {
    use super::LocalConnectorBinding;
    use crate::ConnectorName;

    #[test]
    fn an_open_connector_identity_owns_one_bounded_local_binding() {
        let binding = LocalConnectorBinding::try_new(
            ConnectorName::parse("paimon").unwrap(),
            "catalog",
            [1; 16],
            "filesystem",
        )
        .unwrap();
        assert_eq!(binding.connector_name().as_str(), "paimon");
        assert_eq!(binding.local_binding(), "filesystem");
        assert_eq!(binding.binding_key().catalog_name(), "catalog");
    }
}
