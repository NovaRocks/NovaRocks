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

//! Catalog declarations describe the original admitted instance, not a provider-wide default.
use super::*;
use novarocks_connector_api::connector::ConnectorSessionDefaults;
use novarocks_connector_types::{ConnectorInstanceId, ConnectorProviderBindingKey};
use uuid::Uuid;

/// A neutral projection of CatalogConfigurationObservation. This is metadata, not a
/// lease, permission or Provider I/O capability. FE supplies the original fact.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogPropertyIdentity {
    pub source_entry_id: Uuid,
    pub control_runtime_id: novarocks_connector_types::ConnectorControlRuntimeId,
    pub instance_id: ConnectorInstanceId,
    pub provider_id: ConnectorProviderId,
    pub generation: u64,
    pub binding_key: ConnectorProviderBindingKey,
}

/// The current sealed providers explicitly declare an empty set. Adding a
/// property later replaces this factory at the original composition owner.
pub struct EmptyCatalogPropertyDeclarationFactory {
    provider: ConnectorProviderId,
}
impl EmptyCatalogPropertyDeclarationFactory {
    pub fn new(provider: ConnectorProviderId) -> Self {
        Self { provider }
    }
}
impl CatalogPropertyDeclarationFactory for EmptyCatalogPropertyDeclarationFactory {
    fn provider_id(&self) -> &ConnectorProviderId {
        &self.provider
    }
    fn declarations(
        &self,
        _identity: &CatalogPropertyIdentity,
        _configuration: &[(String, String)],
    ) -> Result<Vec<PropertyDeclaration>, SessionPropertyError> {
        Ok(Vec::new())
    }

    fn declarations_from_defaults(
        &self,
        _identity: &CatalogPropertyIdentity,
        defaults: &ConnectorSessionDefaults,
    ) -> Result<Vec<PropertyDeclaration>, SessionPropertyError> {
        if !defaults.is_empty() {
            return Err(SessionPropertyError::InvalidDeclaration {
                detail: "Provider returned session defaults without declarations",
            });
        }
        Ok(Vec::new())
    }
}

pub trait CatalogPropertyDeclarationFactory: Send + Sync {
    fn provider_id(&self) -> &ConnectorProviderId;
    /// Configuration is borrowed from the same already validated instance.
    /// The factory is pure and may capture that configuration in declarations.
    fn declarations(
        &self,
        _identity: &CatalogPropertyIdentity,
        _configuration: &[(String, String)],
    ) -> Result<Vec<PropertyDeclaration>, SessionPropertyError> {
        Err(SessionPropertyError::InvalidDeclaration {
            detail: "Provider requires the typed session default binding",
        })
    }

    /// Use only values already admitted by the exact Provider generation.
    fn declarations_from_defaults(
        &self,
        _identity: &CatalogPropertyIdentity,
        _defaults: &ConnectorSessionDefaults,
    ) -> Result<Vec<PropertyDeclaration>, SessionPropertyError> {
        Err(SessionPropertyError::InvalidDeclaration {
            detail: "Provider did not install the typed session default binding",
        })
    }
}

#[derive(Clone, Debug)]
pub struct CatalogPropertyMetadata {
    catalog: String,
    identity: Option<CatalogPropertyIdentity>,
    declarations: BTreeMap<String, Arc<PropertyDeclaration>>,
}
impl CatalogPropertyMetadata {
    pub fn local(catalog: impl Into<String>) -> Self {
        Self {
            catalog: catalog.into(),
            identity: None,
            declarations: BTreeMap::new(),
        }
    }
    pub fn catalog(&self) -> &str {
        &self.catalog
    }
    pub fn identity(&self) -> Option<&CatalogPropertyIdentity> {
        self.identity.as_ref()
    }
    pub fn declarations(&self) -> impl Iterator<Item = &PropertyDeclaration> {
        self.declarations.values().map(Arc::as_ref)
    }
    pub fn lookup(&self, name: &str) -> Result<Arc<PropertyDeclaration>, SessionPropertyError> {
        self.declarations
            .get(name)
            .cloned()
            .ok_or_else(|| SessionPropertyError::UnknownProperty {
                name: format!("{}.{name}", self.catalog),
            })
    }
    pub fn prepare_header(
        &self,
        catalog: &str,
        name: &str,
        raw: &str,
    ) -> Result<ValidatedSessionProperty, SessionPropertyError> {
        if self.catalog != catalog {
            return Err(SessionPropertyError::CatalogIdentityMismatch);
        }
        let declaration = self.lookup(name)?;
        let (value, decoded) = decode_header(&declaration, raw).map_err(|error| match error {
            SessionPropertyError::InvalidValue { detail, .. } => {
                SessionPropertyError::InvalidValue {
                    name: format!("{catalog}.{name}"),
                    detail,
                }
            }
            SessionPropertyError::UnsupportedValue { detail, .. } => {
                SessionPropertyError::UnsupportedValue {
                    name: format!("{catalog}.{name}"),
                    detail,
                }
            }
            original => original,
        })?;
        Ok(ValidatedSessionProperty {
            declaration,
            value,
            raw: raw.to_owned(),
            scope: SessionPropertyScope::Catalog {
                catalog: self.catalog.clone(),
                identity: self.identity.clone(),
            },
            constant_source: None,
            decoded,
        })
    }
}
impl SessionPropertyRegistry {
    /// The application resolves the original instance/configuration once. No
    /// metadata cache here can accidentally reuse another catalog generation.
    pub fn bind_catalog(
        &self,
        catalog: &str,
        identity: CatalogPropertyIdentity,
        configuration: &[(String, String)],
    ) -> Result<CatalogPropertyMetadata, SessionPropertyError> {
        self.bind_catalog_properties(catalog, identity, |factory, identity| {
            factory.declarations(identity, configuration)
        })
    }

    pub fn bind_catalog_with_defaults(
        &self,
        catalog: &str,
        identity: CatalogPropertyIdentity,
        defaults: &ConnectorSessionDefaults,
    ) -> Result<CatalogPropertyMetadata, SessionPropertyError> {
        self.bind_catalog_properties(catalog, identity, |factory, identity| {
            factory.declarations_from_defaults(identity, defaults)
        })
    }

    fn bind_catalog_properties(
        &self,
        catalog: &str,
        identity: CatalogPropertyIdentity,
        declare: impl FnOnce(
            &dyn CatalogPropertyDeclarationFactory,
            &CatalogPropertyIdentity,
        ) -> Result<Vec<PropertyDeclaration>, SessionPropertyError>,
    ) -> Result<CatalogPropertyMetadata, SessionPropertyError> {
        if identity.instance_id.as_str() != catalog
            || identity.binding_key.instance_id != identity.instance_id
        {
            return Err(SessionPropertyError::CatalogIdentityMismatch);
        }
        let sources = self
            .catalog_sources
            .get(identity.provider_id.as_str())
            .ok_or(SessionPropertyError::InvalidDeclaration {
                detail: "Catalog provider has no session property declaration factory",
            })?;
        let values = declare(sources.provider.as_ref(), &identity)?;
        if values.iter().any(|value| {
            value.project.is_some()
                || (value.support() == SessionPropertySupport::Applied
                    && value.value_type() == SessionPropertyType::ArrayVarchar)
        }) {
            return Err(SessionPropertyError::ProjectionInvariant);
        }
        let mut declarations = compose_declarations(values)?;
        for declaration in sources.application.values() {
            insert_declaration(&mut declarations, Arc::clone(declaration))?;
        }
        if self.baseline.is_some() && identity.provider_id.as_str() == "iceberg" {
            super::trino_484::append_iceberg_properties(&mut declarations)?;
        }
        Ok(CatalogPropertyMetadata {
            catalog: catalog.to_owned(),
            identity: Some(identity),
            declarations,
        })
    }
}

pub fn admit_catalog_properties(
    port: &dyn SessionCatalogPropertyPort,
    catalog: &str,
) -> Result<Arc<CatalogPropertyMetadata>, SessionPropertyError> {
    match port
        .session_property_catalog(catalog)
        .map_err(SessionPropertyError::Source)?
    {
        SessionCatalogPropertyAdmission::Absent => Err(SessionPropertyError::CatalogNotFound {
            catalog: catalog.to_owned(),
        }),
        SessionCatalogPropertyAdmission::Unavailable(error) => {
            Err(SessionPropertyError::Source(error))
        }
        SessionCatalogPropertyAdmission::Ready(metadata) if metadata.catalog() == catalog => {
            Ok(metadata)
        }
        SessionCatalogPropertyAdmission::Ready(_) => {
            Err(SessionPropertyError::CatalogIdentityMismatch)
        }
    }
}

pub enum SessionCatalogPropertyAdmission {
    Absent,
    Unavailable(QueryServiceError),
    Ready(Arc<CatalogPropertyMetadata>),
}
/// This port only observes the existing admission and immutable declarations.
/// It must not materialize a Provider, create a catalog, or acquire a new lease.
pub trait SessionCatalogPropertyPort: Send + Sync {
    fn session_property_catalog(
        &self,
        catalog: &str,
    ) -> Result<SessionCatalogPropertyAdmission, QueryServiceError>;
}
