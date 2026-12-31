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

//! Connector-owned process-local filesystem access binding.
//!
//! The binding carries only startup-composed credentials, access resolution,
//! and file-I/O runtime services. It is intentionally independent of Core's
//! execution operators and SQL/application lifecycle.

use std::sync::Arc;
#[cfg(test)]
use std::time::Duration;
use std::time::Instant;

use novarocks_connector_api::connector::{
    ConnectorRequestContext, CredentialRenewalPath, ResolvedVendedS3Access, StorageAccessRequest,
};
use novarocks_connector_types::{
    CatalogCredentialMode, CatalogCredentialPurpose, CatalogNonSecretProperty, CatalogProperties,
    CatalogStorageAccessDomainInput, CatalogUncredentialedStorageKind, ConnectorError,
    ConnectorErrorKind, ConnectorName, NodeLocalCredentialReference, StaticCredentialReference,
    StorageAccessDomainId,
};
use novarocks_fs::{
    AcquisitionFailure, AliyunEcsRamRoleConfig, AuthorityCapabilityPath, AuthorityMaterial,
    AuthorityMaterialSource, FileIdentity, FileIoRuntime, FileIoSpawner, FileReadContext,
    FsAccessHandle, FsAccessResolver, FsAccessResources, FsScheme, ObjectStoreAccessContext,
    ObjectStoreEndpointConfig, ObjectStoreSecretMaterial, RefreshExecutor, StorageAuthorityId,
};

use novarocks_cluster_types::ClusterRole;
use novarocks_scalar_types::CanonicalFactWriter;
use sha2::{Digest, Sha256};

use crate::catalog_config::{IcebergS3Deployment, IcebergS3DeploymentAuthority};

use novarocks_fs::file_system_cache::disk::DiskScope;
use novarocks_fs::file_system_cache::{MemoryScope, MemoryStore, MetadataKey};

mod grouping;

/// Role-local resolver for exact deployment-bound credential references.
///
/// The composition root owns the immutable registry. This connector only
/// receives a sealed resolver and never reads configuration or discovers
/// another role's credentials.
/// The catalog identity an execution node authenticates its own credential
/// acquisition with (CAD-1 D1).
///
/// Deliberately not an object-store credential: this material is exchanged for
/// data credentials and never signs a storage request. The two REST shapes are
/// the ones the role-local registry already models.
#[derive(Clone)]
pub enum IcebergRestAuthMaterial {
    Oauth2 {
        client_id: String,
        client_secret: novarocks_fs::SecretValue,
    },
    Bearer {
        token: novarocks_fs::SecretValue,
    },
}

impl std::fmt::Debug for IcebergRestAuthMaterial {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Oauth2 { client_id, .. } => formatter
                .debug_struct("IcebergRestAuthMaterial::Oauth2")
                .field("client_id", client_id)
                .field("client_secret", &"<redacted>")
                .finish(),
            Self::Bearer { .. } => formatter.write_str("IcebergRestAuthMaterial::Bearer(REDACTED)"),
        }
    }
}

pub trait IcebergCredentialResolver: Send + Sync {
    fn resolve_node_local_object_store(
        &self,
        _purpose: CatalogCredentialPurpose,
        _reference: &NodeLocalCredentialReference,
    ) -> Result<novarocks_fs::AliyunEcsRamRoleConfig, ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "role-local resolver provides no node-local object-store source",
        ))
    }

    fn resolve_object_store_static(
        &self,
        reference: &StaticCredentialReference,
    ) -> Result<ObjectStoreSecretMaterial, ConnectorError>;

    fn resolve_object_store_metadata_static(
        &self,
        _reference: &StaticCredentialReference,
    ) -> Result<ObjectStoreSecretMaterial, ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "role-local resolver does not provide Iceberg metadata credentials",
        ))
    }

    /// The execution node's own catalog identity, when this role has one.
    ///
    /// The default refusal is the honest answer for every role that does not:
    /// a coordinator must never resolve one, and an execution node whose
    /// deployment declared no vending binding has nothing to return. Reporting
    /// `Unsupported` here is what lets the authority say "this capability
    /// cannot renew" instead of failing vaguely later.
    fn resolve_data_credential_vending(
        &self,
        _reference: &StaticCredentialReference,
    ) -> Result<IcebergRestAuthMaterial, ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "role-local resolver provides no data-credential-vending identity",
        ))
    }

    /// The coordinator's own catalog-control identity (L16).
    ///
    /// Only a coordinator holds one: it authenticates the control-plane
    /// session of a catalog generation. The default refusal is the answer of
    /// every role that does not. Unlike the vending identity, a catalog that
    /// declares this binding cannot proceed without it, so a caller must not
    /// read `Unsupported` as "no identity".
    fn resolve_catalog_control(
        &self,
        _reference: &StaticCredentialReference,
    ) -> Result<IcebergRestAuthMaterial, ConnectorError> {
        Err(ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "role-local resolver provides no catalog-control identity",
        ))
    }
}

#[derive(Clone)]
enum IcebergStorageAccess {
    NodeLocalObjectStore {
        owner: novarocks_connector_types::CatalogHandle,
        access_domain: StorageAccessDomainId,
        endpoint_config: ObjectStoreEndpointConfig,
        credential_reference: NodeLocalCredentialReference,
    },
    StaticObjectStore {
        access_domain: StorageAccessDomainId,
        endpoint_config: ObjectStoreEndpointConfig,
        credential_reference: StaticCredentialReference,
    },
    DeploymentObjectStore {
        owner: novarocks_connector_types::CatalogHandle,
        access_domain: StorageAccessDomainId,
        endpoint_config: ObjectStoreEndpointConfig,
        material: DeploymentS3Material,
    },
    VendedObjectStore {
        owner: novarocks_connector_types::CatalogHandle,
        endpoint_config: ObjectStoreEndpointConfig,
        /// The frozen, non-secret catalog definition this node re-opens a
        /// control-plane client from when it acquires for itself (CAD-1 D1).
        catalog_definition: Arc<Vec<(String, String)>>,
        /// The role-local identity this node authenticates that acquisition
        /// with. Absent means this deployment declared none, which is the
        /// seeded-without-renewal shape rather than a failure (CAD-1 D11).
        vending_reference: Option<StaticCredentialReference>,
    },
    Uncredentialed {
        connector_name: ConnectorName,
        catalog_name: novarocks_connector_types::CatalogName,
        config_format_version: u32,
        non_secret_properties: Vec<CatalogNonSecretProperty>,
    },
}

#[derive(Clone)]
enum DeploymentS3Material {
    Aws(Arc<dyn novarocks_fs::AwsSigningProvider>),
    Anonymous,
    Static(ObjectStoreSecretMaterial),
    Ecs(AliyunEcsRamRoleConfig),
}

#[derive(Clone)]
pub struct IcebergReadBinding {
    metadata_scope: Option<MemoryScope>,
    disk_scope: Option<DiskScope>,
    deployment_catalog: Option<Arc<CatalogProperties>>,
    development_catalogs: bool,
    execution_rest_authority: Option<Arc<crate::IcebergExecutionRestAuthority>>,
    #[cfg(novarocks_dev_controls)]
    observation_slot: Option<crate::test_observation::IcebergObservationSlot>,
    resources: FsAccessResources,
    range_service: Option<Arc<novarocks_fs::FileRangeService>>,
    credential_resolver: Option<Arc<dyn IcebergCredentialResolver>>,
    credential_purpose: CatalogCredentialPurpose,
    storage_access: Option<IcebergStorageAccess>,
    /// The coordinator identity the catalog definition names for its
    /// control-plane session. Absent when the definition declares none, and
    /// always absent on an execution node: the backend projection of a
    /// catalog definition never carries this binding.
    catalog_control_reference: Option<StaticCredentialReference>,
    /// Whether the catalog definition declares a `DataCredentialVending`
    /// identity for its execution nodes. A fact of the definition, not of this
    /// binding's purpose: the coordinator binds for metadata access yet must
    /// still know whether execution nodes can acquire (L25).
    data_credential_vending_declared: bool,
    request_context: Option<ConnectorRequestContext>,
    /// The bridge this role drives its own catalog calls on.
    ///
    /// Optional on purpose: only an execution node acquires data credentials
    /// under its own identity, so only an execution-node composition installs
    /// one. A binding without it cannot declare a renewing authority, which is
    /// the seeded-without-renewal shape rather than a silent downgrade.
    catalog_runtime: Option<crate::resources::IcebergCatalogRuntime>,
}

/// Connector-local credentials selected for one Iceberg object-store location.
/// This is process-local construction state, never a connector handle or
/// durable catalog property.
#[derive(Clone, Debug)]
pub struct IcebergObjectStoreBinding {
    bucket: String,
    endpoint_config: ObjectStoreEndpointConfig,
}

impl IcebergObjectStoreBinding {
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub fn endpoint_config(&self) -> &ObjectStoreEndpointConfig {
        &self.endpoint_config
    }
}

impl std::fmt::Debug for IcebergReadBinding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("IcebergReadBinding")
            .field(
                "storage_access",
                &self.storage_access.as_ref().map(|_| "<bound>"),
            )
            .finish_non_exhaustive()
    }
}

impl IcebergReadBinding {
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn test_storage_authority_registry(
        &self,
    ) -> &Arc<novarocks_fs::StorageAuthorityRegistry> {
        self.resources.storage_authority_registry()
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_test_observation(
        mut self,
        slot: crate::test_observation::IcebergObservationSlot,
    ) -> Self {
        self.observation_slot = Some(slot);
        self
    }
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn test_observation(
        &self,
    ) -> Option<&crate::test_observation::IcebergObservationSlot> {
        self.observation_slot.as_ref()
    }

    /// Builds an Iceberg filesystem binding from resources supplied by the
    /// process composition root.
    pub fn from_resources(resources: FsAccessResources) -> Self {
        Self {
            resources,
            range_service: None,
            credential_resolver: None,
            credential_purpose: CatalogCredentialPurpose::ObjectStoreData,
            storage_access: None,
            catalog_control_reference: None,
            data_credential_vending_declared: false,
            request_context: None,
            catalog_runtime: None,
            execution_rest_authority: None,
            metadata_scope: None,
            disk_scope: None,
            deployment_catalog: None,
            development_catalogs: false,
            #[cfg(novarocks_dev_controls)]
            observation_slot: None,
        }
    }

    /// Build the process template for the admitted catalog management mode.
    pub fn for_role_resources(
        resources: FsAccessResources,
        role: ClusterRole,
        development_catalogs: bool,
    ) -> Self {
        let credential_purpose = match role {
            ClusterRole::Coordinator => CatalogCredentialPurpose::ObjectStoreMetadata,
            ClusterRole::Worker => CatalogCredentialPurpose::ObjectStoreData,
        };
        Self {
            credential_purpose,
            development_catalogs: cfg!(novarocks_dev_controls) && development_catalogs,
            ..Self::from_resources(resources)
        }
    }

    /// Build a role-local template that can be rebound only to an admitted
    /// immutable catalog definition.
    pub fn with_credential_resolver(
        resources: FsAccessResources,
        credential_resolver: Arc<dyn IcebergCredentialResolver>,
    ) -> Self {
        Self {
            resources,
            range_service: None,
            credential_resolver: Some(credential_resolver),
            credential_purpose: CatalogCredentialPurpose::ObjectStoreData,
            storage_access: None,
            catalog_control_reference: None,
            data_credential_vending_declared: false,
            request_context: None,
            catalog_runtime: None,
            execution_rest_authority: None,
            metadata_scope: None,
            disk_scope: None,
            deployment_catalog: None,
            development_catalogs: false,
            #[cfg(novarocks_dev_controls)]
            observation_slot: None,
        }
    }

    /// Build the FE generation template used only for metadata, manifest and
    /// statistics observation. It cannot select an execution-data credential.
    pub fn with_metadata_credential_resolver(
        resources: FsAccessResources,
        credential_resolver: Arc<dyn IcebergCredentialResolver>,
    ) -> Self {
        Self {
            resources,
            range_service: None,
            credential_resolver: Some(credential_resolver),
            credential_purpose: CatalogCredentialPurpose::ObjectStoreMetadata,
            storage_access: None,
            catalog_control_reference: None,
            data_credential_vending_declared: false,
            request_context: None,
            catalog_runtime: None,
            execution_rest_authority: None,
            metadata_scope: None,
            disk_scope: None,
            deployment_catalog: None,
            development_catalogs: false,
            #[cfg(novarocks_dev_controls)]
            observation_slot: None,
        }
    }

    /// Bind a catalog definition to its exact, role-local credential
    /// resolver. The catalog carrier contains only non-secret facts. A vended
    /// data binding records the attempt-owned acquisition mode without placing
    /// response credentials in this generation template.
    pub fn from_catalog_properties(
        resources: FsAccessResources,
        credential_resolver: Arc<dyn IcebergCredentialResolver>,
        properties: &CatalogProperties,
    ) -> Result<Self, ConnectorError> {
        Self::from_catalog_properties_for_purpose(
            resources,
            credential_resolver,
            CatalogCredentialPurpose::ObjectStoreData,
            properties,
        )
    }

    fn from_catalog_properties_for_purpose(
        resources: FsAccessResources,
        credential_resolver: Arc<dyn IcebergCredentialResolver>,
        credential_purpose: CatalogCredentialPurpose,
        properties: &CatalogProperties,
    ) -> Result<Self, ConnectorError> {
        if properties.connector_name().as_str() != "iceberg" {
            return Err(invalid(
                "Iceberg access binding received another provider kind",
            ));
        }
        let connector_name = ConnectorName::parse("iceberg").map_err(|error| {
            ConnectorError::new(ConnectorErrorKind::Internal, error.to_string())
        })?;
        let non_secret_properties = properties
            .execution_properties()
            .iter()
            .map(|property| CatalogNonSecretProperty::try_new(property.key(), property.value()))
            .collect::<Result<Vec<_>, _>>()?;
        let object_store_binding = properties
            .credential_bindings()
            .iter()
            .find(|binding| binding.purpose() == credential_purpose);

        let endpoint_config =
            crate::catalog_config::object_store_endpoint_config_from_catalog_properties(
                &properties
                    .execution_properties()
                    .iter()
                    .map(|property| (property.key().to_string(), property.value().to_string()))
                    .collect::<Vec<_>>(),
            )
            .map_err(invalid)?;

        let storage_access = match object_store_binding {
            Some(binding) => {
                let endpoint_config = endpoint_config.ok_or_else(|| {
                    invalid("Iceberg object-store binding missing endpoint config")
                })?;
                match binding.mode() {
                    CatalogCredentialMode::Static(reference) => {
                        let domain_input = CatalogStorageAccessDomainInput::try_new(
                            connector_name,
                            properties.handle().catalog_name().clone(),
                            properties.config_format_version(),
                            non_secret_properties,
                            binding.clone(),
                            None,
                        )?;
                        IcebergStorageAccess::StaticObjectStore {
                            access_domain: domain_input.derive_access_domain(),
                            endpoint_config,
                            credential_reference: reference.clone(),
                        }
                    }
                    CatalogCredentialMode::NodeLocal(reference) => {
                        let domain_input = CatalogStorageAccessDomainInput::try_new(
                            connector_name,
                            properties.handle().catalog_name().clone(),
                            properties.config_format_version(),
                            non_secret_properties,
                            binding.clone(),
                            None,
                        )?;
                        // Resolve only the immutable definition here. Material
                        // acquisition starts at the actual signing boundary.
                        credential_resolver
                            .resolve_node_local_object_store(credential_purpose, reference)?;
                        IcebergStorageAccess::NodeLocalObjectStore {
                            owner: properties.handle().clone(),
                            access_domain: domain_input.derive_access_domain(),
                            endpoint_config,
                            credential_reference: reference.clone(),
                        }
                    }
                    CatalogCredentialMode::Vended => IcebergStorageAccess::VendedObjectStore {
                        owner: properties.handle().clone(),
                        endpoint_config,
                        catalog_definition: Arc::new(
                            properties
                                .execution_properties()
                                .iter()
                                .map(|property| {
                                    (property.key().to_string(), property.value().to_string())
                                })
                                .collect(),
                        ),
                        vending_reference: vending_reference(properties),
                    },
                }
            }
            None => {
                if endpoint_config.is_some() {
                    return Err(invalid(
                        "Iceberg object-store endpoint requires an exact object-store credential binding",
                    ));
                }
                IcebergStorageAccess::Uncredentialed {
                    connector_name,
                    catalog_name: properties.handle().catalog_name().clone(),
                    config_format_version: properties.config_format_version(),
                    non_secret_properties,
                }
            }
        };
        Ok(Self {
            resources,
            range_service: None,
            credential_resolver: Some(credential_resolver),
            credential_purpose,
            storage_access: Some(storage_access),
            catalog_control_reference: catalog_control_reference(properties),
            data_credential_vending_declared: vending_reference(properties).is_some(),
            request_context: None,
            catalog_runtime: None,
            execution_rest_authority: None,
            metadata_scope: None,
            disk_scope: None,
            deployment_catalog: None,
            development_catalogs: false,
            #[cfg(novarocks_dev_controls)]
            observation_slot: None,
        })
    }

    /// Bind the prepared settings of a locally installed static catalog.
    /// The public definition carries no credential material or references.
    pub fn bind_role_deployment(
        &self,
        properties: &CatalogProperties,
        storage: Option<&IcebergS3Deployment>,
    ) -> Result<Self, ConnectorError> {
        if self.deployment_catalog.is_some()
            || self.development_catalogs
            || properties.connector_name().as_str() != "iceberg"
        {
            return Err(invalid(
                "Iceberg access does not accept this static catalog definition",
            ));
        }
        if !properties.credential_bindings().is_empty()
            || !properties.execution_properties().is_empty()
        {
            return Err(invalid(
                "Iceberg static catalog cannot carry legacy execution properties or credential references",
            ));
        }
        let owner = properties.handle();
        if let Some(authority) = &self.execution_rest_authority
            && (authority.handle() != owner
                || !storage.is_some_and(|storage| {
                    storage.role() == ClusterRole::Worker
                        && matches!(storage.authority(), IcebergS3DeploymentAuthority::Vended)
                }))
        {
            return Err(invalid(
                "Iceberg BE REST authority differs from the installed storage deployment",
            ));
        }
        let uncredentialed = IcebergStorageAccess::Uncredentialed {
            connector_name: properties.connector_name().clone(),
            catalog_name: owner.catalog_name().clone(),
            config_format_version: properties.config_format_version(),
            non_secret_properties: Vec::new(),
        };
        let mut binding = self.clone();
        binding.deployment_catalog = Some(Arc::new(properties.clone()));
        binding.credential_resolver = None;
        binding.catalog_control_reference = None;
        binding.data_credential_vending_declared = false;
        binding.storage_access = Some(uncredentialed);
        if let Some(storage) = storage {
            binding.install_deployment_s3(properties, storage)?;
        }
        Ok(binding)
    }

    fn install_deployment_s3(
        &mut self,
        properties: &CatalogProperties,
        storage: &IcebergS3Deployment,
    ) -> Result<(), ConnectorError> {
        let owner = properties.handle();
        self.credential_purpose = match storage.role() {
            ClusterRole::Coordinator => CatalogCredentialPurpose::ObjectStoreMetadata,
            ClusterRole::Worker => CatalogCredentialPurpose::ObjectStoreData,
        };
        let (kind, material) = match storage.authority() {
            IcebergS3DeploymentAuthority::DefaultChain
            | IcebergS3DeploymentAuthority::WebIdentity
            | IcebergS3DeploymentAuthority::AssumeRole { .. } => (
                "aws",
                DeploymentS3Material::Aws(
                    storage
                        .aws
                        .clone()
                        .ok_or_else(|| invalid("AWS storage identity is not installed"))?,
                ),
            ),
            IcebergS3DeploymentAuthority::Anonymous => {
                ("anonymous", DeploymentS3Material::Anonymous)
            }
            IcebergS3DeploymentAuthority::Unbound => return Ok(()),
            IcebergS3DeploymentAuthority::Static(material) => {
                ("static", DeploymentS3Material::Static(material.clone()))
            }
            IcebergS3DeploymentAuthority::Ecs(definition) => {
                ("ecs", DeploymentS3Material::Ecs(definition.clone()))
            }
            IcebergS3DeploymentAuthority::Vended => {
                if storage.role() == ClusterRole::Worker && self.execution_rest_authority.is_none()
                {
                    return Err(invalid(
                        "Iceberg BE vended storage requires an exact local REST authority",
                    ));
                }
                self.data_credential_vending_declared = true;
                self.storage_access = Some(IcebergStorageAccess::VendedObjectStore {
                    owner: owner.clone(),
                    endpoint_config: deployment_s3_endpoint(storage)?,
                    catalog_definition: Arc::new(Vec::new()),
                    vending_reference: None,
                });
                return Ok(());
            }
        };
        let mut domain = CanonicalFactWriter::new("novarocks.iceberg.deployment-storage-access", 1);
        domain.text(owner.catalog_name().as_str());
        domain.bytes(owner.version().as_bytes());
        domain.text(kind);
        domain.u32(match storage.role() {
            ClusterRole::Coordinator => 0,
            ClusterRole::Worker => 1,
        });
        let access_domain =
            StorageAccessDomainId::from_bytes(Sha256::digest(domain.finish()).into());
        self.storage_access = Some(IcebergStorageAccess::DeploymentObjectStore {
            owner: owner.clone(),
            access_domain,
            endpoint_config: deployment_s3_endpoint(storage)?,
            material,
        });
        Ok(())
    }

    /// Rebind this role-local template to one immutable catalog definition.
    /// A deployed definition can only reuse its exact role-local binding.
    /// Development templates accept validated uncredentialed definitions.
    pub fn bind_catalog(&self, properties: &CatalogProperties) -> Result<Self, ConnectorError> {
        if let Some(deployment) = &self.deployment_catalog {
            return (deployment.as_ref() == properties)
                .then(|| self.clone())
                .ok_or_else(|| {
                    invalid("Iceberg storage deployment belongs to another catalog definition")
                });
        }
        if self
            .execution_rest_authority
            .as_ref()
            .is_some_and(|authority| authority.handle() != properties.handle())
        {
            return Err(invalid(
                "Iceberg REST authority belongs to another catalog generation",
            ));
        }
        if self.development_catalogs {
            return self.bind_development_catalog(properties);
        }
        let resolver = self.credential_resolver.clone().ok_or_else(|| {
            invalid("Iceberg catalog access binding has no role-local credential resolver")
        })?;
        let bound = Self::from_catalog_properties_for_purpose(
            self.resources.clone(),
            resolver,
            self.credential_purpose,
            properties,
        )?;
        Ok(Self {
            catalog_runtime: self.catalog_runtime.clone(),
            execution_rest_authority: self.execution_rest_authority.clone(),
            metadata_scope: self.metadata_scope.clone(),
            disk_scope: self.disk_scope.clone(),
            deployment_catalog: self.deployment_catalog.clone(),
            development_catalogs: self.development_catalogs,
            #[cfg(novarocks_dev_controls)]
            observation_slot: self.observation_slot.clone(),
            range_service: self.range_service.clone(),
            ..bound
        })
    }

    fn bind_development_catalog(
        &self,
        properties: &CatalogProperties,
    ) -> Result<Self, ConnectorError> {
        if properties.connector_name().as_str() != "iceberg"
            || self.execution_rest_authority.is_some()
        {
            return Err(invalid(
                "Iceberg development access requires an uncredentialed Iceberg catalog",
            ));
        }
        novarocks_connector_api::connector::DevMemoryCatalogDefinition::try_new(
            properties.handle(),
            properties.clone(),
        )
        .map_err(|error| invalid(error.to_string()))?;
        let non_secret_properties = properties
            .execution_properties()
            .iter()
            .map(|property| CatalogNonSecretProperty::try_new(property.key(), property.value()))
            .collect::<Result<Vec<_>, _>>()?;
        let mut binding = self.clone();
        binding.deployment_catalog = Some(Arc::new(properties.clone()));
        binding.storage_access = Some(IcebergStorageAccess::Uncredentialed {
            connector_name: properties.connector_name().clone(),
            catalog_name: properties.handle().catalog_name().clone(),
            config_format_version: properties.config_format_version(),
            non_secret_properties,
        });
        Ok(binding)
    }

    /// Whether the catalog this binding was bound for declares a
    /// `DataCredentialVending` identity for its execution nodes.
    pub(crate) fn declares_data_credential_vending(&self) -> bool {
        self.data_credential_vending_declared
    }

    /// Resolve the coordinator identity that authenticates this catalog's
    /// control-plane session (L16).
    ///
    /// `None` means the catalog definition declares no `CatalogControl`
    /// binding, and the coordinator's REST requests then carry no
    /// Authorization. A declared binding this role cannot resolve is an
    /// error, never "no identity": silently dropping a declared identity
    /// would send the session unauthenticated.
    pub fn resolve_catalog_control_identity(
        &self,
    ) -> Result<Option<IcebergRestAuthMaterial>, ConnectorError> {
        let Some(reference) = self.catalog_control_reference.as_ref() else {
            return Ok(None);
        };
        let resolver = self.credential_resolver.as_ref().ok_or_else(|| {
            invalid("Iceberg catalog-control binding has no role-local credential resolver")
        })?;
        resolver.resolve_catalog_control(reference).map(Some)
    }

    /// Install the bridge this role drives its own catalog calls on.
    ///
    /// Only an execution-node composition calls this. Without it a vended
    /// binding still works — it is seeded and cannot renew — so the absence is
    /// a deployment fact rather than a construction error (CAD-1 D11).
    pub fn with_catalog_runtime(
        mut self,
        catalog_runtime: crate::resources::IcebergCatalogRuntime,
    ) -> Self {
        self.catalog_runtime = Some(catalog_runtime);
        self
    }

    /// Share the exact catalog generation's prepared BE REST authority.
    pub(crate) fn with_execution_rest_authority(
        mut self,
        authority: Arc<crate::IcebergExecutionRestAuthority>,
    ) -> Self {
        self.execution_rest_authority = Some(authority);
        self
    }

    /// Install the BE-owned shared scan range scheduler. The service remains
    /// process-local and is never carried in a plan or connector handle.
    pub fn with_range_service(
        mut self,
        range_service: Arc<novarocks_fs::FileRangeService>,
    ) -> Self {
        self.range_service = Some(range_service);
        self
    }

    /// Explicit convenience constructor for composition roots that do not
    /// retain a reusable [`FsAccessResources`] bundle.
    pub fn new(
        object_store_config: Option<novarocks_fs::ObjectStoreConfig>,
        access_resolver: FsAccessResolver,
        file_runtime: Arc<dyn FileIoRuntime>,
        refresh_executor: Arc<dyn novarocks_fs::RefreshExecutor>,
        file_io_spawner: Arc<dyn FileIoSpawner>,
    ) -> Self {
        let pool = Arc::new(
            novarocks_fs::ObjectStoreProviderPool::new(
                novarocks_fs::ObjectStoreProviderPoolOptions::default(),
            )
            .expect("build object-store provider pool"),
        );
        let resources = FsAccessResources::new(
            pool,
            access_resolver,
            file_runtime,
            refresh_executor,
            file_io_spawner,
        );
        let access_domain = StorageAccessDomainId::from_bytes([0x54; 32]);
        let storage_access = match object_store_config.as_ref() {
            Some(config) => IcebergStorageAccess::StaticObjectStore {
                access_domain,
                endpoint_config: config.endpoint_config(),
                credential_reference: StaticCredentialReference::try_new(
                    "iceberg-test-object-store",
                    "test",
                )
                .expect("build test static credential reference"),
            },
            None => IcebergStorageAccess::Uncredentialed {
                connector_name: ConnectorName::parse("iceberg")
                    .expect("static Iceberg connector name"),
                catalog_name: novarocks_connector_types::CatalogName::try_from_canonical(
                    "iceberg-test",
                )
                .expect("build test catalog name"),
                config_format_version: 1,
                non_secret_properties: vec![],
            },
        };
        let resolver = Arc::new(TestCredentialResolver {
            object_store_config,
        });
        Self {
            resources,
            range_service: None,
            credential_resolver: Some(resolver),
            credential_purpose: CatalogCredentialPurpose::ObjectStoreData,
            storage_access: Some(storage_access),
            catalog_control_reference: None,
            data_credential_vending_declared: false,
            request_context: None,
            catalog_runtime: None,
            execution_rest_authority: None,
            metadata_scope: None,
            disk_scope: None,
            deployment_catalog: None,
            development_catalogs: false,
            #[cfg(novarocks_dev_controls)]
            observation_slot: None,
        }
    }

    /// Called at catalog materialization, never per statement. Reinstalling
    /// the same template can change both the endpoint and the credentials.
    pub(crate) fn with_cache_policy(
        self,
        policy: crate::catalog_config::IcebergCachePolicy,
        owner: &novarocks_connector_types::CatalogHandle,
    ) -> Self {
        use crate::catalog_config::IcebergCachePolicy;
        let mut binding =
            self.with_metadata_cache_enabled(policy == IcebergCachePolicy::MetadataMemory);
        binding.disk_scope = (policy == IcebergCachePolicy::Disk).then(|| {
            // Credentials and their hashes never enter a persistent key. For
            // these deployments, only this installation proves equivalence.
            let mut facts = CanonicalFactWriter::new("novarocks.iceberg.public-cache-source", 1);
            facts.u32(u32::from(
                binding.credential_purpose == CatalogCredentialPurpose::ObjectStoreMetadata,
            ));
            match &binding.storage_access {
                Some(IcebergStorageAccess::Uncredentialed { .. }) => facts.text("local"),
                Some(IcebergStorageAccess::DeploymentObjectStore {
                    material: DeploymentS3Material::Anonymous,
                    endpoint_config: endpoint,
                    ..
                }) => {
                    facts.text("anonymous");
                    facts.text(&endpoint.endpoint);
                    facts.text(endpoint.region.as_deref().unwrap_or_default());
                    facts.text(&format!(
                        "{:?}/{:?}",
                        endpoint.protocol, endpoint.enable_path_style_access
                    ));
                }
                _ => return DiskScope::installed(owner),
            };
            DiskScope::stable(owner, &Sha256::digest(facts.finish()).into())
        });
        binding
    }

    pub(crate) fn disk_enabled(&self) -> bool {
        self.disk_scope.is_some() && self.disk_available()
    }

    fn attach_pages(&self, access: FsAccessHandle) -> FsAccessHandle {
        match (&self.disk_scope, self.resources.disk_store()) {
            (Some(scope), Some(store)) => {
                access.with_authorized_pages(store.bind(scope.clone(), None))
            }
            _ => access,
        }
    }

    pub(crate) fn with_metadata_cache_enabled(mut self, enabled: bool) -> Self {
        self.metadata_scope = if enabled
            && self.credential_purpose == CatalogCredentialPurpose::ObjectStoreMetadata
        {
            self.deployment_catalog
                .as_ref()
                .map(|properties| MemoryScope::new(properties.handle().clone()))
        } else {
            None
        };
        self
    }

    pub(crate) fn disk_available(&self) -> bool {
        self.resources.disk_store().is_some()
    }

    pub(crate) fn metadata_store(&self) -> Option<&Arc<MemoryStore>> {
        self.metadata_scope.as_ref()?;
        self.resources.memory_store()
    }

    /// Iceberg calls this only for immutable metadata reached through a live
    /// table observation. Use the exact same selection for the lookup and GET.
    pub(crate) async fn authorized_metadata(
        &self,
        location: &str,
    ) -> Result<(FsAccessHandle, MetadataKey, Arc<MemoryStore>), ConnectorError> {
        let (Some(scope), Some(store)) = (&self.metadata_scope, self.resources.memory_store())
        else {
            return Err(invalid("metadata input has no bound cache"));
        };
        let (handle, domain) = self.authorized_metadata_access(location).await?;
        Ok((handle, scope.key(domain, location), Arc::clone(store)))
    }

    /// Cache reads bypass the HTTP signer that normally admits the object
    /// store phase. Acquire it before starting credential I/O, so the original
    /// request can drive that acquisition even if this reader is cancelled.
    async fn authorize_shared_read(
        &self,
        credentials: &ObjectStoreAccessContext<'_>,
        location: &str,
        cancellation: &novarocks_fs::FileCancellation,
    ) -> Result<(), ConnectorError> {
        let request = self.request_context();
        let admitted = if credentials.uses_storage_authority()
            && let Some(original) = request
            && original.io_admission().is_some()
        {
            original
                .admit_selected_io(self.selected_io_dependency(location)?)
                .await?
                .map(|phase| original.clone().with_io_phase(phase))
        } else {
            None
        };
        credentials
            .authorize_cache(admitted.as_ref().or(request), cancellation)
            .await
            .map_err(file_error)
    }

    pub(crate) async fn authorized_metadata_access(
        &self,
        location: &str,
    ) -> Result<(FsAccessHandle, StorageAccessDomainId), ConnectorError> {
        let (domain, locations, credentials) = self.access_resolution([location])?;
        let request = self.request_context();
        let cancellation = request
            .map(novarocks_fs::FileCancellation::from_connector_request)
            .unwrap_or_default();
        if let Some(access) = &credentials {
            self.authorize_shared_read(access, location, &cancellation)
                .await?;
        }
        let handle = self
            .resources
            .access_resolver()
            .resolve_locations_async(domain, locations, credentials, &cancellation)
            .await
            .map_err(file_error)?;
        let handle = match request {
            Some(request) => handle.with_request_context(request.clone()),
            None => handle,
        };
        Ok((self.attach_pages(handle), domain))
    }

    /// Bind this provider template to one admitted request. This local view is
    /// carried only by an active reader or writer, never by a table or handle.
    pub(crate) fn request_context(&self) -> Option<&ConnectorRequestContext> {
        self.request_context.as_ref()
    }

    pub(crate) fn with_credential_set(
        mut self,
        set_id: novarocks_connector_types::CredentialSetId,
    ) -> Self {
        self.request_context = self
            .request_context
            .map(|request| request.with_credential_set_id(set_id));
        self
    }

    pub fn for_request(&self, request_context: ConnectorRequestContext) -> Self {
        Self {
            resources: self.resources.clone(),
            range_service: self.range_service.clone(),
            credential_resolver: self.credential_resolver.clone(),
            credential_purpose: self.credential_purpose,
            storage_access: self.storage_access.clone(),
            catalog_control_reference: self.catalog_control_reference.clone(),
            data_credential_vending_declared: self.data_credential_vending_declared,
            request_context: Some(request_context),
            catalog_runtime: self.catalog_runtime.clone(),
            execution_rest_authority: self.execution_rest_authority.clone(),
            metadata_scope: self.metadata_scope.clone(),
            disk_scope: self.disk_scope.clone(),
            deployment_catalog: self.deployment_catalog.clone(),
            development_catalogs: self.development_catalogs,
            #[cfg(novarocks_dev_controls)]
            observation_slot: self.observation_slot.clone(),
        }
    }

    pub(crate) fn operation_control(
        &self,
    ) -> Option<Arc<dyn novarocks_connector_api::connector::ConnectorOperationControl>> {
        self.request_context.as_ref().map(|request| {
            Arc::new(request.clone())
                as Arc<dyn novarocks_connector_api::connector::ConnectorOperationControl>
        })
    }

    pub(crate) fn deployment_vending_catalog(
        &self,
    ) -> Option<&novarocks_connector_types::CatalogHandle> {
        let (Some(properties), Some(IcebergStorageAccess::VendedObjectStore { owner, .. })) =
            (&self.deployment_catalog, &self.storage_access)
        else {
            return None;
        };
        (self.credential_purpose == CatalogCredentialPurpose::ObjectStoreMetadata
            && properties.handle() == owner)
            .then_some(owner)
    }

    /// Whether object-store access is intentionally unavailable until this
    /// binding is rebound to an admitted request. Callers use this only to
    /// defer optional startup capability probes; actual I/O must still call
    /// [`Self::resolve_access`] and therefore remains fail-closed.
    pub(crate) fn requires_request_storage_resolver(&self) -> bool {
        matches!(
            self.storage_access,
            Some(IcebergStorageAccess::VendedObjectStore { .. })
        )
    }

    /// Resolve the startup-composed object-store credentials for an Iceberg
    /// output location. Local/HDFS paths intentionally return no object-store
    /// binding; object-store paths must name a bucket and have explicit BE
    /// credentials.
    pub fn object_store_binding_for_location(
        &self,
        location: &str,
    ) -> Result<Option<IcebergObjectStoreBinding>, String> {
        let location = self
            .resources
            .access_resolver()
            .parse_location(location)
            .map_err(|error| format!("parse Iceberg output location: {error}"))?;
        if location.scheme() != novarocks_fs::FsScheme::ObjectStore {
            return Ok(None);
        }
        let bucket = location.authority().ok_or_else(|| {
            format!(
                "Iceberg object-store output location is missing a bucket: {}",
                location.original()
            )
        })?;
        let endpoint_config = match self.storage_access.as_ref() {
            Some(IcebergStorageAccess::StaticObjectStore {
                endpoint_config, ..
            })
            | Some(IcebergStorageAccess::NodeLocalObjectStore {
                endpoint_config, ..
            })
            | Some(IcebergStorageAccess::DeploymentObjectStore {
                endpoint_config, ..
            }) => endpoint_config.clone(),
            _ => {
                return Err(
                    "Iceberg output location lacks a deployment-bound object-store source".into(),
                );
            }
        };
        Ok(Some(IcebergObjectStoreBinding {
            bucket: bucket.to_string(),
            endpoint_config,
        }))
    }

    pub fn is_object_store_location(&self, location: &str) -> Result<bool, String> {
        self.resources
            .access_resolver()
            .parse_location(location)
            .map(|location| location.scheme() == FsScheme::ObjectStore)
            .map_err(|error| format!("parse Iceberg output location: {error}"))
    }

    /// Borrow the original endpoint selection before any credential loader or
    /// operator is constructed. Bucket/user/path never define an HTTP domain.
    pub(crate) fn selected_io_dependency(
        &self,
        location: &str,
    ) -> Result<novarocks_resource_api::SharedDependency, ConnectorError> {
        let endpoint = match self.storage_access.as_ref() {
            Some(IcebergStorageAccess::StaticObjectStore {
                endpoint_config, ..
            })
            | Some(IcebergStorageAccess::NodeLocalObjectStore {
                endpoint_config, ..
            })
            | Some(IcebergStorageAccess::VendedObjectStore {
                endpoint_config, ..
            })
            | Some(IcebergStorageAccess::DeploymentObjectStore {
                endpoint_config, ..
            }) => Some(endpoint_config),
            _ => None,
        };
        self.resources
            .access_resolver()
            .selected_dependency(location, endpoint)
            .map_err(file_error)
    }

    /// Same explicit binding and pool, awaited directly by metadata I/O.
    pub(crate) async fn resolve_access_for_request_async(
        &self,
        location: &str,
    ) -> Result<FsAccessHandle, ConnectorError> {
        let Some(request) = self.request_context.as_ref() else {
            return self.resolve_access(location);
        };
        self.resolve_group_for_request(std::iter::once(location), request)
            .await
    }

    /// Select access for every original URI and bind each HTTP call to the request.
    pub(crate) async fn resolve_group_for_request<I, S>(
        &self,
        locations: I,
        request: &ConnectorRequestContext,
    ) -> Result<FsAccessHandle, ConnectorError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let (domain, locations, access) = self.access_resolution(locations)?;
        let cancellation = novarocks_fs::FileCancellation::from_connector_request(request);
        self.resources
            .access_resolver()
            .resolve_locations_async(domain, locations, access, &cancellation)
            .await
            .map(|access| access.with_request_context(request.clone()))
            .map_err(file_error)
    }
    pub(crate) async fn admit_owned_stream(
        &self,
        location: &str,
    ) -> Result<Option<novarocks_connector_api::connector::ConnectorIoPermit>, ConnectorError> {
        match self.request_context.as_ref() {
            Some(request) => {
                request
                    .admit_selected_io(self.selected_io_dependency(location)?)
                    .await
            }
            None => Ok(None),
        }
    }

    pub(crate) async fn admit_non_http_io(
        &self,
        location: &str,
    ) -> Result<Option<novarocks_connector_api::connector::ConnectorIoPermit>, ConnectorError> {
        let Some(request) = self.request_context.as_ref() else {
            return Ok(None);
        };
        if self
            .resources
            .access_resolver()
            .parse_location(location)
            .map_err(file_error)?
            .scheme()
            == FsScheme::ObjectStore
        {
            // The S3 signer admits the actual SDK-selected request before
            // credential acquisition, and retains it in the real response.
            return Ok(None);
        }
        request
            .admit_selected_io(self.selected_io_dependency(location)?)
            .await
    }

    pub fn resolve_access(&self, location: &str) -> Result<FsAccessHandle, ConnectorError> {
        self.resolve_access_for_locations(std::iter::once(location))
    }

    pub fn resolve_access_for_locations<I, S>(
        &self,
        locations: I,
    ) -> Result<FsAccessHandle, ConnectorError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let (access_domain, locations, object_store_access) = self.access_resolution(locations)?;
        self.resources
            .access_resolver()
            .resolve_locations(access_domain, locations, object_store_access)
            .map(|access| match self.request_context.as_ref() {
                Some(request) => access.with_request_context(request.clone()),
                None => access,
            })
            .map_err(file_error)
    }

    /// Awaited [`Self::resolve_access_for_locations`] for a read that must
    /// not block: it waits for a shared object-store client under the read's
    /// own stop and deadline instead of parking a thread.
    pub async fn resolve_access_for_locations_async<I, S>(
        &self,
        locations: I,
        context: &FileReadContext,
    ) -> Result<FsAccessHandle, ConnectorError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.resolve_reader_access(locations, context, false).await
    }

    pub(crate) async fn resolve_file_input(
        &self,
        path: &str,
        context: &FileReadContext,
        reference: Option<novarocks_fs::FileReference>,
    ) -> Result<FsAccessHandle, ConnectorError> {
        let access = self
            .resolve_reader_access([path], context, reference.is_some())
            .await?;
        Ok(match reference {
            Some(reference) => access.with_page_reference(reference),
            None => access,
        })
    }

    pub(crate) async fn resolve_reader_access<I, S>(
        &self,
        locations: I,
        context: &FileReadContext,
        shared: bool,
    ) -> Result<FsAccessHandle, ConnectorError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        context.check_active().map_err(file_error)?;
        let (access_domain, locations, object_store_access) = self.access_resolution(locations)?;
        let cancellation = context.bounded_cancellation();
        let resolver = self.resources.access_resolver();
        // A shared hit has no signer. Authorize the very same credential
        // selection used to resolve the operator, including fill-only reads.
        if shared
            && self.disk_enabled()
            && let Some(credentials) = &object_store_access
        {
            self.authorize_shared_read(credentials, &locations[0], &cancellation)
                .await?;
        }
        resolver
            .resolve_locations_async(access_domain, locations, object_store_access, &cancellation)
            .await
            .map(|access| {
                if shared {
                    self.attach_pages(access)
                } else {
                    access
                }
            })
            .map(|access| match self.request_context.as_ref() {
                Some(request) => access.with_request_context(request.clone()),
                None => access,
            })
            .map_err(file_error)
    }

    /// Everything a resolution needs before it reaches the filesystem
    /// resolver: the access domain, the locations, and the object-store
    /// access this binding holds for them.
    fn access_resolution<I, S>(
        &self,
        locations: I,
    ) -> Result<
        (
            StorageAccessDomainId,
            Vec<String>,
            Option<ObjectStoreAccessContext<'_>>,
        ),
        ConnectorError,
    >
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let locations = locations
            .into_iter()
            .map(|location| location.as_ref().to_string())
            .collect::<Vec<_>>();
        let first = locations
            .first()
            .ok_or_else(|| invalid("Iceberg filesystem locations are empty"))?;
        let parsed = self
            .resources
            .access_resolver()
            .parse_location(first)
            .map_err(file_error)?;
        if let Some(properties) = &self.deployment_catalog
            && !self.development_catalogs
            && parsed.scheme() != FsScheme::ObjectStore
        {
            let domain = uncredentialed_access_domain(
                properties.connector_name(),
                properties.handle().catalog_name(),
                properties.config_format_version(),
                Vec::new(),
                &parsed,
            )?;
            return Ok((domain, locations, None));
        }
        if let Some(IcebergStorageAccess::DeploymentObjectStore {
            owner,
            access_domain,
            endpoint_config,
            material,
        }) = &self.storage_access
        {
            let access = match material {
                DeploymentS3Material::Aws(provider) => ObjectStoreAccessContext::for_aws(
                    endpoint_config.clone(),
                    owner.clone(),
                    provider.clone(),
                    self.resources.object_store_provider_pool(),
                ),
                DeploymentS3Material::Anonymous => ObjectStoreAccessContext::for_anonymous_s3(
                    endpoint_config.clone(),
                    owner.clone(),
                    self.resources.object_store_provider_pool(),
                ),
                DeploymentS3Material::Static(material) => {
                    ObjectStoreAccessContext::for_deployment_static(
                        endpoint_config.clone(),
                        owner.clone(),
                        material.clone(),
                        self.resources.object_store_provider_pool(),
                    )
                }
                DeploymentS3Material::Ecs(definition) => self.ecs_object_store_access(
                    owner,
                    endpoint_config,
                    definition,
                    AuthorityCapabilityPath::DeploymentEcs(self.credential_purpose),
                    &locations,
                )?,
            };
            return Ok((*access_domain, locations, Some(access)));
        }
        if matches!(
            self.storage_access.as_ref(),
            Some(IcebergStorageAccess::VendedObjectStore { .. })
        ) {
            return self.vended_access_resolution(locations, parsed.scheme());
        }
        let access_domain = self.access_domain_for_location(&parsed)?;
        let object_store_access = if matches!(
            self.storage_access,
            Some(IcebergStorageAccess::NodeLocalObjectStore { .. })
        ) {
            Some(self.node_local_object_store_access(&locations)?)
        } else {
            self.object_store_access_context_for_scheme(parsed.scheme())?
        };
        Ok((access_domain, locations, object_store_access))
    }

    fn access_domain_for_location(
        &self,
        location: &novarocks_fs::FsLocation,
    ) -> Result<StorageAccessDomainId, ConnectorError> {
        match self.storage_access.as_ref().ok_or_else(|| {
            invalid("Iceberg filesystem operation has no admitted storage capability")
        })? {
            IcebergStorageAccess::StaticObjectStore { access_domain, .. }
            | IcebergStorageAccess::NodeLocalObjectStore { access_domain, .. }
            | IcebergStorageAccess::DeploymentObjectStore { access_domain, .. } => {
                if location.scheme() != FsScheme::ObjectStore {
                    return Err(invalid(
                        "Iceberg object-store capability cannot resolve an uncredentialed location",
                    ));
                }
                Ok(*access_domain)
            }
            IcebergStorageAccess::VendedObjectStore { .. } => Err(invalid(
                "Iceberg vended object-store access must resolve through the query storage resolver",
            )),
            IcebergStorageAccess::Uncredentialed {
                connector_name,
                catalog_name,
                config_format_version,
                non_secret_properties,
            } => uncredentialed_access_domain(
                connector_name,
                catalog_name,
                *config_format_version,
                non_secret_properties.clone(),
                location,
            ),
        }
    }

    /// Decline a worker operation when the selected endpoint requires a
    /// private grant. The coordinator can still use that grant for metadata.
    pub(crate) fn admit_worker_location(&self, location: &str) -> Result<(), ConnectorError> {
        let Some(IcebergStorageAccess::VendedObjectStore { owner, .. }) = &self.storage_access
        else {
            return Ok(());
        };
        let access = self.resolve_vended_location(owner, location)?;
        if access.binding().source.is_role_local() {
            return Ok(());
        }
        let reason = match access.renewal_path() {
            Some(
                novarocks_connector_api::connector::CredentialRenewalPath::LoadTableDelegation {
                    ..
                },
            ) => "Worker table delegation requires client-supplied catalog credentials",
            _ => "The selected file endpoint requires coordinator-only authorization",
        };
        Err(ConnectorError::new(ConnectorErrorKind::Unsupported, reason))
    }

    fn resolve_vended_location(
        &self,
        owner: &novarocks_connector_types::CatalogHandle,
        location: &str,
    ) -> Result<ResolvedVendedS3Access, ConnectorError> {
        let resolver = self
            .request_context
            .as_ref()
            .and_then(ConnectorRequestContext::storage_resolver)
            .ok_or_else(|| {
                invalid("Iceberg vended object-store operation has no query storage resolver")
            })?;
        let set_id = self
            .request_context
            .as_ref()
            .and_then(ConnectorRequestContext::credential_set_id)
            .ok_or_else(|| invalid("Iceberg storage request has no table credential set"))?;
        resolver.resolve_vended_s3(&StorageAccessRequest::try_new(
            owner.clone(),
            set_id,
            location,
        )?)
    }

    fn vended_access_resolution(
        &self,
        locations: Vec<String>,
        scheme: FsScheme,
    ) -> Result<
        (
            StorageAccessDomainId,
            Vec<String>,
            Option<ObjectStoreAccessContext<'_>>,
        ),
        ConnectorError,
    > {
        if scheme != FsScheme::ObjectStore {
            return Err(invalid(
                "Iceberg vended object-store capability cannot resolve an uncredentialed location",
            ));
        }
        let IcebergStorageAccess::VendedObjectStore {
            owner,
            endpoint_config,
            catalog_definition,
            vending_reference,
        } = self
            .storage_access
            .as_ref()
            .expect("checked vended storage access")
        else {
            unreachable!("vended path requires vended storage access");
        };
        let resolved = locations
            .iter()
            .map(|location| self.resolve_vended_location(owner, location))
            .collect::<Result<Vec<_>, _>>()?;
        let mut resolved = resolved.into_iter();
        let selected = resolved
            .next()
            .ok_or_else(|| invalid("Iceberg filesystem locations are empty"))?;
        if resolved.any(|other| {
            grouping::vended_selection(&other) != grouping::vended_selection(&selected)
        }) {
            return Err(invalid(
                "Iceberg vended filesystem locations require different credential selections",
            ));
        }
        // The authority is looked up, never minted here. The operator pool now
        // keys on the authority identity, so a resolution that built its own
        // owner would leave the resident operator signing with the one it
        // captured at construction: material installed later would never reach
        // it, and it would stop working once that first material expired. The
        // registry is what keeps the signer and the pool key the same object
        // (CAD-1 D0 with D10).
        // Whether this role can acquire is decided once, here, and it is a
        // fact about the role rather than about the read.
        //
        // Two ways to hold a renewal, and only one of them can apply. A
        // coordinator already holds the provider capability, because it planned
        // the query in this process; an execution node holds an identity and an
        // announced path instead. They key differently, so the two never share
        // an authority even when one process runs both roles (D0 with D9).
        // Neither is the seeded shape, which D11 keeps first-class rather than
        // degraded.
        if selected.seed().is_some() && selected.seed_grant().is_none() {
            return Err(invalid(
                "Iceberg vended seed has no original grant identity",
            ));
        }
        let in_process_provider = selected.provider().cloned();
        let renewal = match (&self.execution_rest_authority, &in_process_provider) {
            (Some(_), Some(_)) => {
                return Err(invalid(
                    "BE REST authority cannot use another role's acquisition provider",
                ));
            }
            (Some(deployment), None) => {
                Some(self.deployment_vended_renewal(deployment, selected.renewal_path())?)
            }
            (None, Some(_)) => None,
            (None, None) => {
                self.vended_renewal_identity(vending_reference.as_ref(), selected.renewal_path())?
            }
        };
        let capability = match (&in_process_provider, &renewal) {
            (Some(provider), _) => {
                if provider.identity().renewal_path() != selected.renewal_path()
                    || !provider
                        .identity()
                        .prefixes()
                        .contains(selected.matched_prefix())
                {
                    return Err(invalid(
                        "Iceberg in-process acquisition differs from its original selection",
                    ));
                }
                AuthorityCapabilityPath::InProcessProvider(provider.identity().clone())
            }
            (None, Some(renewal)) => renewal.capability_path(),
            (None, None) => AuthorityCapabilityPath::SeededWithoutRenewal {
                grant: selected.seed_grant(),
            },
        };
        let authority_id =
            StorageAuthorityId::new(owner.clone(), selected.matched_prefix().clone(), capability)
                .with_selection(&selected);
        let catalog_definition = Arc::clone(catalog_definition);
        let catalog_name = owner.catalog_name().as_str().to_string();
        // The factory runs only on first residence. Building the client on
        // every resolution would give a process-lived authority a fresh OAuth2
        // exchange per scan.
        // Expiry retires only the material. The original authority still
        // owns acquisition, even when no usable seed remains.
        if selected.seed_grant().is_some()
            && selected.seed().is_none()
            && !selected.refresh_enabled()
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::PermissionDenied,
                "The selected storage credential expired and refresh is disabled",
            ));
        }
        let seed_expiration = selected.seed().map(|seed| {
            seed.not_after_unix_ms()
                .map(|end| crate::authority_source::monotonic_not_after(end, Instant::now()))
        });

        let authority = self
            .resources
            .storage_authority_registry()
            .authority_for_grant(
                selected.acquisition_scope(),
                &authority_id,
                Instant::now(),
                || {
                    let source: Arc<dyn AuthorityMaterialSource> =
                        match (in_process_provider, renewal) {
                            (Some(provider), _) => Arc::new(
                                crate::authority_source::IcebergAuthorityMaterialSource::new(
                                    Arc::clone(provider.refresher()),
                                    selected.matched_prefix().clone(),
                                ),
                            ),
                            (None, Some(renewal)) => Arc::new(
                                crate::authority_source::IcebergAuthorityMaterialSource::new(
                                    Arc::new(renewal.into_refresher(
                                        catalog_name,
                                        catalog_definition,
                                        selected.matched_prefix().clone(),
                                    )),
                                    selected.matched_prefix().clone(),
                                ),
                            ),
                            (None, None) => Arc::new(SeededWithoutRenewal),
                        };
                    // This closure runs under the registry's unique miss. A hit
                    // neither clones old secrets nor overwrites renewed material.
                    let seed = selected
                        .seed()
                        .zip(seed_expiration)
                        .map(|(seed, expiration)| {
                            AuthorityMaterial::new(
                                seed.access_key_id().clone(),
                                seed.secret_access_key().clone(),
                                Some(seed.session_token().clone()),
                                expiration,
                            )
                        });
                    (source, seed)
                },
            );
        let object_store_access = ObjectStoreAccessContext::for_authority(
            endpoint_config.clone(),
            authority,
            self.resources.object_store_provider_pool(),
        );
        Ok((
            selected.storage_access_domain_id(),
            locations,
            Some(object_store_access),
        ))
    }

    /// Decide, once per resolution, whether this role can acquire for itself.
    ///
    /// Three distinguishable answers, in the order they are ruled out:
    ///
    /// * the catalog declared no vending binding, or advertised no acquisition
    ///   address — nothing to acquire against;
    /// * this role has no such identity (`Unsupported` from its own registry),
    ///   which is what a coordinator always answers;
    /// * this role has one — and then it must also have the catalog bridge to
    ///   use it, or its composition is wrong and says so rather than quietly
    ///   downgrading to a seeded authority.
    fn vended_renewal_identity(
        &self,
        vending_reference: Option<&StaticCredentialReference>,
        renewal_path: Option<&CredentialRenewalPath>,
    ) -> Result<Option<VendedRenewalIdentity>, ConnectorError> {
        let (Some(reference), Some(announced)) = (vending_reference, renewal_path) else {
            return Ok(None);
        };
        let resolver = self.credential_resolver.as_ref().ok_or_else(|| {
            invalid("Iceberg vended binding has no role-local credential resolver")
        })?;
        let material = match resolver.resolve_data_credential_vending(reference) {
            Ok(material) => material,
            Err(error) if error.kind() == ConnectorErrorKind::Unsupported => return Ok(None),
            Err(error) => return Err(error),
        };
        let runtime = self.catalog_runtime.clone().ok_or_else(|| {
            invalid(
                "Iceberg role holds a data-credential-vending identity but no catalog runtime to use it",
            )
        })?;
        Ok(Some(VendedRenewalIdentity {
            authorization: VendedRenewalAuthorization::Legacy {
                reference: reference.clone(),
                material,
            },
            path: crate::execution_authority::ExecutionNodeAcquisitionPath::project(announced)?,
            runtime,
        }))
    }

    fn deployment_vended_renewal(
        &self,
        authority: &Arc<crate::IcebergExecutionRestAuthority>,
        announced: Option<&CredentialRenewalPath>,
    ) -> Result<VendedRenewalIdentity, ConnectorError> {
        let announced = announced.ok_or_else(|| {
            invalid("Iceberg BE REST credential vending requires the original table route")
        })?;
        let path = crate::execution_authority::ExecutionNodeAcquisitionPath::project(announced)?;
        authority.require_route(path.routing())?;
        let runtime = self
            .catalog_runtime
            .clone()
            .ok_or_else(|| invalid("Iceberg BE REST authority has no catalog runtime to use it"))?;
        Ok(VendedRenewalIdentity {
            authorization: VendedRenewalAuthorization::Deployment {
                authority: Arc::clone(authority),
                route: announced.clone(),
            },
            path,
            runtime,
        })
    }

    fn node_local_definition(
        &self,
        credential_reference: &NodeLocalCredentialReference,
    ) -> Result<AliyunEcsRamRoleConfig, ConnectorError> {
        let resolver = self
            .credential_resolver
            .as_ref()
            .ok_or_else(|| invalid("Iceberg node-local binding has no role-local resolver"))?;
        resolver.resolve_node_local_object_store(self.credential_purpose, credential_reference)
    }

    fn node_local_object_store_access(
        &self,
        locations: &[String],
    ) -> Result<ObjectStoreAccessContext<'_>, ConnectorError> {
        let Some(IcebergStorageAccess::NodeLocalObjectStore {
            owner,
            endpoint_config,
            credential_reference,
            ..
        }) = &self.storage_access
        else {
            return Err(invalid("Iceberg node-local storage binding is absent"));
        };
        let definition = self.node_local_definition(credential_reference)?;
        let capability = AuthorityCapabilityPath::NodeLocalProvider {
            purpose: self.credential_purpose,
            principal: credential_reference.clone(),
            provider: definition.clone(),
        };
        self.ecs_object_store_access(owner, endpoint_config, &definition, capability, locations)
    }

    fn ecs_object_store_access(
        &self,
        owner: &novarocks_connector_types::CatalogHandle,
        endpoint_config: &ObjectStoreEndpointConfig,
        definition: &AliyunEcsRamRoleConfig,
        capability: AuthorityCapabilityPath,
        locations: &[String],
    ) -> Result<ObjectStoreAccessContext<'_>, ConnectorError> {
        let scope = definition
            .scope_for_locations(locations)
            .map_err(file_error)?;
        let id = StorageAuthorityId::new(owner.clone(), scope, capability);
        let authority =
            self.resources
                .storage_authority_registry()
                .authority(&id, Instant::now(), || {
                    (
                        definition.material_source(self.resources.file_runtime().clone()),
                        None,
                    )
                });
        Ok(ObjectStoreAccessContext::for_authority(
            endpoint_config.clone(),
            authority,
            self.resources.object_store_provider_pool(),
        ))
    }

    fn object_store_access_context_for_scheme(
        &self,
        scheme: FsScheme,
    ) -> Result<Option<ObjectStoreAccessContext<'_>>, ConnectorError> {
        if scheme == FsScheme::ObjectStore {
            let (endpoint_config, secret_material) = self.object_store_access_context()?;
            let IcebergStorageAccess::StaticObjectStore {
                credential_reference,
                ..
            } = self
                .storage_access
                .as_ref()
                .expect("checked by object-store access context")
            else {
                return Err(invalid(
                    "Iceberg object-store operation lacks an exact binding",
                ));
            };
            return Ok(Some(ObjectStoreAccessContext::for_static(
                endpoint_config,
                credential_reference.clone(),
                secret_material,
                self.resources.object_store_provider_pool(),
            )));
        }
        Ok(None)
    }

    fn object_store_access_context(
        &self,
    ) -> Result<(ObjectStoreEndpointConfig, ObjectStoreSecretMaterial), ConnectorError> {
        let IcebergStorageAccess::StaticObjectStore {
            endpoint_config,
            credential_reference,
            ..
        } = self.storage_access.as_ref().ok_or_else(|| {
            invalid("Iceberg filesystem operation has no admitted storage capability")
        })?
        else {
            return Err(invalid(
                "Iceberg object-store operation lacks an exact binding",
            ));
        };
        let resolver = self.credential_resolver.as_ref().ok_or_else(|| {
            invalid("Iceberg object-store operation has no role-local credential resolver")
        })?;
        let secret_material = match self.credential_purpose {
            CatalogCredentialPurpose::ObjectStoreMetadata => {
                resolver.resolve_object_store_metadata_static(credential_reference)?
            }
            CatalogCredentialPurpose::ObjectStoreData => {
                resolver.resolve_object_store_static(credential_reference)?
            }
            CatalogCredentialPurpose::CatalogControl
            | CatalogCredentialPurpose::DataCredentialVending => {
                // Neither is a storage credential. The vending identity is the
                // thing an execution node exchanges for data credentials; it
                // never signs an object-store request itself.
                return Err(invalid(
                    "Iceberg filesystem binding cannot sign with a catalog identity",
                ));
            }
        };
        Ok((endpoint_config.clone(), secret_material))
    }

    pub fn file_read_context(
        &self,
        cancellation: novarocks_fs::FileCancellation,
        deadline: std::time::Instant,
    ) -> Result<FileReadContext, ConnectorError> {
        self.storage_access.as_ref().ok_or_else(|| {
            invalid("Iceberg filesystem operation has no admitted storage capability")
        })?;
        let range = match &self.range_service {
            None => None,
            Some(service) => {
                let binding = self
                    .request_context
                    .as_ref()
                    .and_then(ConnectorRequestContext::scan_binding)
                    .ok_or_else(|| invalid("BE Iceberg scan requires an exact execution source"))?;
                let scope = novarocks_fs::FileRangeScope::from_connector(&binding.range_scope());
                Some(service.bind(
                    scope,
                    binding.observation().clone(),
                    binding.delivery().clone(),
                ))
            }
        };
        Ok(FileReadContext {
            turn: None,
            cancellation,
            deadline: Some(deadline),
            runtime: Arc::clone(self.resources.file_runtime()),
            io_spawner: Arc::clone(self.resources.file_io_spawner()),
            range,
        })
    }

    pub fn file_size(
        &self,
        path: &str,
        access: &FsAccessHandle,
        context: &FileReadContext,
    ) -> Result<u64, ConnectorError> {
        let file = access
            .bind_location(path, FileIdentity::new(path, 0, None))
            .map_err(|error| {
                ConnectorError::new(ConnectorErrorKind::InvalidRequest, error.to_string())
            })?;
        let cancellation = context.cancellation.clone();
        context
            .runtime
            .block_on_u64(Box::pin(async move { file.stat(&cancellation).await }))
            .map_err(crate::file_reader::map_file_error)
    }
}

/// The data-credential-vending binding this catalog declared, if any.
///
/// It is deliberately a separate purpose from the object-store binding: the
/// same catalog names one identity it signs storage requests with and another
/// it exchanges for storage credentials, and collapsing them would let a
/// coordinator's control identity reach an execution node (CAD-1 D9).
fn vending_reference(properties: &CatalogProperties) -> Option<StaticCredentialReference> {
    properties
        .credential_bindings()
        .iter()
        .find(|binding| binding.purpose() == CatalogCredentialPurpose::DataCredentialVending)
        .and_then(|binding| match binding.mode() {
            CatalogCredentialMode::Static(reference) => Some(reference.clone()),
            // Binding admission rejects NodeLocal for this purpose; neither
            // storage mode is a catalog credential-vending principal.
            CatalogCredentialMode::Vended | CatalogCredentialMode::NodeLocal(_) => None,
        })
}

/// The catalog-control binding this catalog declared, if any.
///
/// Its own purpose for the same reason as the vending binding: the
/// coordinator's control identity and an execution node's acquisition
/// identity are different principals (CAD-1 D9). The backend projection of a
/// catalog definition drops this binding, so an execution node never sees it.
fn catalog_control_reference(properties: &CatalogProperties) -> Option<StaticCredentialReference> {
    properties
        .credential_bindings()
        .iter()
        .find(|binding| binding.purpose() == CatalogCredentialPurpose::CatalogControl)
        .and_then(|binding| binding.static_reference().cloned())
}

fn invalid(message: impl Into<String>) -> ConnectorError {
    ConnectorError::new(ConnectorErrorKind::InvalidRequest, message.into())
}

/// The acquisition capability a CAD-1 M1 consumer does not have yet.
///
/// Material still arrives through the coordinator's supply path, so an Iceberg
/// One role's ability to acquire data credentials for itself, resolved before
/// the authority identity is formed because the identity depends on it.
fn uncredentialed_access_domain(
    connector_name: &ConnectorName,
    catalog_name: &novarocks_connector_types::CatalogName,
    config_format_version: u32,
    non_secret_properties: Vec<CatalogNonSecretProperty>,
    location: &novarocks_fs::FsLocation,
) -> Result<StorageAccessDomainId, ConnectorError> {
    let (kind, authority) = match location.scheme() {
        FsScheme::Local => (CatalogUncredentialedStorageKind::Local, None),
        FsScheme::Hdfs => (CatalogUncredentialedStorageKind::Hdfs, location.authority()),
        FsScheme::ObjectStore => {
            return Err(invalid(
                "Iceberg object-store location has no admitted exact credential binding",
            ));
        }
    };
    CatalogStorageAccessDomainInput::try_new_uncredentialed(
        connector_name.clone(),
        catalog_name.clone(),
        config_format_version,
        non_secret_properties,
        kind,
        authority,
    )
    .map(|input| input.derive_access_domain())
}

fn deployment_s3_endpoint(
    storage: &IcebergS3Deployment,
) -> Result<ObjectStoreEndpointConfig, ConnectorError> {
    let region = storage
        .signing_region()
        .ok_or_else(|| invalid("Iceberg S3 region is unresolved"))?;
    let endpoint = match storage.endpoint() {
        Some(endpoint) => endpoint.to_owned(),
        None => {
            if !region
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
            {
                return Err(invalid("Iceberg S3 region requires an explicit endpoint"));
            }
            let suffix = if region.starts_with("cn-") {
                "amazonaws.com.cn"
            } else {
                "amazonaws.com"
            };
            format!("https://s3.{region}.{suffix}")
        }
    };
    Ok(ObjectStoreEndpointConfig {
        endpoint,
        enable_path_style_access: Some(storage.path_style_access()),
        protocol: storage.protocol(),
        region: Some(region.to_owned()),
        retry_max_times: None,
        retry_min_delay_ms: None,
        retry_max_delay_ms: None,
        timeout_ms: None,
        io_timeout_ms: None,
    })
}

struct VendedRenewalIdentity {
    authorization: VendedRenewalAuthorization,
    path: crate::execution_authority::ExecutionNodeAcquisitionPath,
    runtime: crate::resources::IcebergCatalogRuntime,
}

enum VendedRenewalAuthorization {
    Legacy {
        reference: StaticCredentialReference,
        material: IcebergRestAuthMaterial,
    },
    Deployment {
        authority: Arc<crate::IcebergExecutionRestAuthority>,
        route: CredentialRenewalPath,
    },
}

impl std::fmt::Debug for VendedRenewalIdentity {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("VendedRenewalIdentity")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl VendedRenewalIdentity {
    /// The authority identity this acquisition forms.
    ///
    /// Principal and path both belong in it: two roles acquiring the same scope
    /// along different paths, or under different principals, are different
    /// clients and must not share a provider-pool entry (CAD-1 D0, D7).
    fn capability_path(&self) -> AuthorityCapabilityPath {
        let reference = match &self.authorization {
            VendedRenewalAuthorization::Deployment { route, .. } => {
                return AuthorityCapabilityPath::DeploymentRestRoute(route.clone());
            }
            VendedRenewalAuthorization::Legacy { reference, .. } => reference,
        };
        match &self.path {
            crate::execution_authority::ExecutionNodeAcquisitionPath::CredentialsEndpoint {
                routing,
                table,
            } => AuthorityCapabilityPath::CredentialsEndpoint {
                principal: reference.clone(),
                routing: routing.clone(),
                table: table.clone(),
            },
            crate::execution_authority::ExecutionNodeAcquisitionPath::LoadTableDelegation {
                routing,
                table,
                expected_table_uuid,
            } => AuthorityCapabilityPath::LoadTableDelegation {
                principal: reference.clone(),
                routing: routing.clone(),
                namespace: Arc::from(table.namespace().to_url_string().as_str()),
                table: Arc::from(table.name()),
                table_uuid: Arc::from(expected_table_uuid.to_string().as_str()),
            },
        }
    }

    fn into_refresher(
        self,
        catalog_name: String,
        catalog_definition: Arc<Vec<(String, String)>>,
        scope: novarocks_connector_types::StorageCredentialScope,
    ) -> crate::execution_authority::ExecutionNodeCredentialsEndpointRefresher {
        use crate::execution_authority::ExecutionNodeCredentialsEndpointRefresher;
        match self.authorization {
            VendedRenewalAuthorization::Legacy { material, .. } => {
                ExecutionNodeCredentialsEndpointRefresher::new(
                    catalog_name,
                    catalog_definition.as_ref().clone(),
                    material,
                    self.runtime,
                    self.path,
                    scope,
                )
            }
            VendedRenewalAuthorization::Deployment { authority, .. } => {
                ExecutionNodeCredentialsEndpointRefresher::for_deployment(
                    authority,
                    self.runtime,
                    self.path,
                    scope,
                )
            }
        }
    }
}

/// vended authority is `AuthorityCapabilityPath::SeededWithoutRenewal` and
/// `StorageAuthority` structurally never reaches either method: it only
/// acquires along a capability path that can renew.
struct SeededWithoutRenewal;

impl AuthorityMaterialSource for SeededWithoutRenewal {
    fn acquire(&self, _deadline: Instant) -> Result<AuthorityMaterial, AcquisitionFailure> {
        Err(AcquisitionFailure::NoRenewalCapability)
    }
}

impl RefreshExecutor for SeededWithoutRenewal {
    fn execute(&self, _job: Box<dyn FnOnce() + Send + 'static>) {
        // Dropping a refresh job would strand whoever is waiting on it, so
        // this stays a loud contract violation rather than a silent no-op.
        debug_assert!(
            false,
            "a seeded storage authority must never schedule a refresh"
        );
    }
}

fn file_error(error: novarocks_fs::FileError) -> ConnectorError {
    invalid(error.to_string())
}

struct TestCredentialResolver {
    object_store_config: Option<novarocks_fs::ObjectStoreConfig>,
}

impl IcebergCredentialResolver for TestCredentialResolver {
    fn resolve_object_store_static(
        &self,
        reference: &StaticCredentialReference,
    ) -> Result<ObjectStoreSecretMaterial, ConnectorError> {
        let expected = StaticCredentialReference::try_new("iceberg-test-object-store", "test")
            .expect("static test credential reference");
        if reference != &expected {
            return Err(invalid(
                "test credential resolver received an unexpected reference",
            ));
        }
        self.object_store_config
            .as_ref()
            .map(novarocks_fs::ObjectStoreConfig::secret_material)
            .ok_or_else(|| invalid("test credential resolver has no object-store material"))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod catalog_control_tests {
    use std::sync::Arc;

    use super::*;
    use novarocks_connector_types::{
        CatalogCredentialBinding, CatalogCredentialMode, CatalogCredentialPurpose, CatalogHandle,
        CatalogName, CatalogProperties, CatalogProperty, CatalogVersion, ConnectorName,
        CredentialConsumerRole,
    };
    use novarocks_fs::{TokioFileIoRuntime, TokioFileIoSpawner};

    fn control_reference() -> StaticCredentialReference {
        StaticCredentialReference::try_new("coordinator", "v1").expect("control reference")
    }

    fn rest_catalog_properties(with_control: bool) -> CatalogProperties {
        let mut bindings = vec![
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::ObjectStoreData,
                CredentialConsumerRole::Worker,
                CatalogCredentialMode::Vended,
            )
            .expect("vended binding"),
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::DataCredentialVending,
                CredentialConsumerRole::Worker,
                CatalogCredentialMode::Static(
                    StaticCredentialReference::try_new("executor", "v1").expect("reference"),
                ),
            )
            .expect("vending binding"),
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::ObjectStoreMetadata,
                CredentialConsumerRole::Coordinator,
                CatalogCredentialMode::Static(
                    StaticCredentialReference::try_new("metadata", "v1").expect("reference"),
                ),
            )
            .expect("metadata binding"),
        ];
        if with_control {
            bindings.push(
                CatalogCredentialBinding::try_new(
                    CatalogCredentialPurpose::CatalogControl,
                    CredentialConsumerRole::Coordinator,
                    CatalogCredentialMode::Static(control_reference()),
                )
                .expect("control binding"),
            );
        }
        CatalogProperties::new(
            CatalogHandle::new(
                CatalogName::parse("control-test").expect("catalog"),
                CatalogVersion::from_bytes([0x43; 32]),
            ),
            ConnectorName::parse("iceberg").expect("static connector name"),
            1,
            vec![
                CatalogProperty::new("aws.s3.endpoint", "http://minio:9000").expect("endpoint"),
                CatalogProperty::new("iceberg.catalog.type", "rest").expect("type"),
                CatalogProperty::new("uri", "http://rest:8181/catalog").expect("uri"),
            ],
            bindings,
        )
        .expect("catalog properties")
    }

    /// A resolver modelling one exact role: a coordinator holds the control
    /// identity, an execution node structurally has none.
    struct ControlResolver {
        material: Option<IcebergRestAuthMaterial>,
    }

    impl IcebergCredentialResolver for ControlResolver {
        fn resolve_object_store_static(
            &self,
            _reference: &StaticCredentialReference,
        ) -> Result<ObjectStoreSecretMaterial, ConnectorError> {
            Err(invalid("this test resolver vends no object-store material"))
        }

        fn resolve_catalog_control(
            &self,
            reference: &StaticCredentialReference,
        ) -> Result<IcebergRestAuthMaterial, ConnectorError> {
            assert_eq!(reference, &control_reference());
            self.material.clone().ok_or_else(|| {
                ConnectorError::new(
                    ConnectorErrorKind::Unsupported,
                    "role-local resolver provides no catalog-control identity",
                )
            })
        }
    }

    struct DefaultResolver;

    impl IcebergCredentialResolver for DefaultResolver {
        fn resolve_object_store_static(
            &self,
            _reference: &StaticCredentialReference,
        ) -> Result<ObjectStoreSecretMaterial, ConnectorError> {
            Err(invalid("this test resolver vends no object-store material"))
        }
    }

    fn resources(runtime: &tokio::runtime::Runtime) -> FsAccessResources {
        FsAccessResources::new(
            Arc::new(
                novarocks_fs::ObjectStoreProviderPool::new(
                    novarocks_fs::ObjectStoreProviderPoolOptions::default(),
                )
                .expect("provider pool"),
            ),
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        )
    }

    #[test]
    fn the_coordinator_metadata_binding_resolves_its_declared_control_identity() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        // The coordinator's generation binds its metadata template to the
        // admitted definition; the control identity travels with that bind.
        let template = IcebergReadBinding::with_metadata_credential_resolver(
            resources(&runtime),
            Arc::new(ControlResolver {
                material: Some(IcebergRestAuthMaterial::Bearer {
                    token: novarocks_fs::SecretValue::new("control-token"),
                }),
            }),
        );
        let bound = template
            .bind_catalog(&rest_catalog_properties(true))
            .expect("bound coordinator binding");

        match bound
            .resolve_catalog_control_identity()
            .expect("declared identity resolves")
        {
            Some(IcebergRestAuthMaterial::Bearer { token }) => {
                assert_eq!(token.expose_secret(), "control-token");
            }
            other => panic!("unexpected control identity: {other:?}"),
        }
    }

    /// The coordinator binds for metadata access, yet still learns that its
    /// execution nodes hold a vending identity: route admission (L25) reads
    /// the definition, not the purpose this role bound for.
    #[test]
    fn the_coordinator_metadata_binding_reports_the_declared_vending_identity() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let template = IcebergReadBinding::with_metadata_credential_resolver(
            resources(&runtime),
            Arc::new(DefaultResolver),
        );
        assert!(!template.declares_data_credential_vending());
        let bound = template
            .bind_catalog(&rest_catalog_properties(false))
            .expect("bound coordinator binding");
        assert!(bound.declares_data_credential_vending());
    }

    #[test]
    fn a_definition_without_a_control_binding_has_no_coordinator_identity() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let binding = IcebergReadBinding::from_catalog_properties(
            resources(&runtime),
            Arc::new(ControlResolver {
                material: Some(IcebergRestAuthMaterial::Bearer {
                    token: novarocks_fs::SecretValue::new("unused"),
                }),
            }),
            &rest_catalog_properties(false),
        )
        .expect("binding");

        assert!(
            binding
                .resolve_catalog_control_identity()
                .expect("an absent binding is an answer")
                .is_none()
        );
    }

    #[test]
    fn a_declared_control_identity_the_role_cannot_resolve_is_an_error() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        for resolver in [
            Arc::new(ControlResolver { material: None }) as Arc<dyn IcebergCredentialResolver>,
            Arc::new(DefaultResolver),
        ] {
            let binding = IcebergReadBinding::from_catalog_properties(
                resources(&runtime),
                resolver,
                &rest_catalog_properties(true),
            )
            .expect("binding");
            let error = binding
                .resolve_catalog_control_identity()
                .expect_err("a declared identity is never silently dropped");
            assert_eq!(error.kind(), ConnectorErrorKind::Unsupported);
        }
    }

    #[test]
    fn the_execution_projection_never_carries_the_control_identity() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let projected = rest_catalog_properties(true)
            .backend_execution_projection()
            .expect("backend projection");
        let binding = IcebergReadBinding::from_catalog_properties(
            resources(&runtime),
            Arc::new(ControlResolver {
                material: Some(IcebergRestAuthMaterial::Bearer {
                    token: novarocks_fs::SecretValue::new("must-not-reach-backend"),
                }),
            }),
            &projected,
        )
        .expect("backend binding");

        assert!(
            binding
                .resolve_catalog_control_identity()
                .expect("projection has no control binding")
                .is_none()
        );
    }
}

#[cfg(test)]
mod node_local_tests {
    use super::*;
    use novarocks_connector_types::{
        CatalogCredentialBinding, CatalogHandle, CatalogName, CatalogProperty, CatalogVersion,
        CredentialConsumerRole,
    };
    use novarocks_fs::{
        AliyunEcsRamRoleConfig, ObjectStoreProviderPool, TokioFileIoRuntime, TokioFileIoSpawner,
    };

    struct NodeLocalResolver;
    impl IcebergCredentialResolver for NodeLocalResolver {
        fn resolve_object_store_static(
            &self,
            _: &StaticCredentialReference,
        ) -> Result<ObjectStoreSecretMaterial, ConnectorError> {
            panic!("node-local mode cannot export a static snapshot")
        }
        fn resolve_node_local_object_store(
            &self,
            purpose: CatalogCredentialPurpose,
            reference: &NodeLocalCredentialReference,
        ) -> Result<AliyunEcsRamRoleConfig, ConnectorError> {
            assert_eq!(purpose, CatalogCredentialPurpose::ObjectStoreData);
            assert_eq!(reference.name(), "ecs-data");
            AliyunEcsRamRoleConfig::try_new("test-role", vec!["s3://bucket/allowed/".into()])
                .map_err(file_error)
        }
    }
    pub(super) fn binding(runtime: &tokio::runtime::Runtime) -> IcebergReadBinding {
        let properties = CatalogProperties::new(
            CatalogHandle::new(
                CatalogName::parse("node-local-test").unwrap(),
                CatalogVersion::from_bytes([0x49; 32]),
            ),
            ConnectorName::parse("iceberg").unwrap(),
            3,
            vec![
                CatalogProperty::new(
                    "aws.s3.endpoint",
                    "https://s3.oss-cn-beijing-internal.aliyuncs.com",
                )
                .unwrap(),
                CatalogProperty::new("aws.s3.enable_path_style_access", "false").unwrap(),
                CatalogProperty::new("aws.s3.region", "cn-beijing").unwrap(),
            ],
            vec![
                CatalogCredentialBinding::try_new(
                    CatalogCredentialPurpose::ObjectStoreData,
                    CredentialConsumerRole::Worker,
                    CatalogCredentialMode::NodeLocal(
                        NodeLocalCredentialReference::try_new("ecs-data", "v1").unwrap(),
                    ),
                )
                .unwrap(),
            ],
        )
        .unwrap();
        let resources = FsAccessResources::new(
            Arc::new(
                ObjectStoreProviderPool::new(
                    novarocks_fs::ObjectStoreProviderPoolOptions::default(),
                )
                .unwrap(),
            ),
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        );
        IcebergReadBinding::from_catalog_properties(
            resources,
            Arc::new(NodeLocalResolver),
            &properties,
        )
        .unwrap()
    }

    #[test]
    fn node_local_binding_is_lazy_and_reuses_its_original_authority() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let binding = binding(&runtime);
        let facts = binding
            .object_store_binding_for_location("s3://bucket/allowed/data")
            .unwrap()
            .unwrap();
        assert_eq!(facts.bucket(), "bucket");
        assert_eq!(
            facts.endpoint_config().region.as_deref(),
            Some("cn-beijing")
        );
        // Both operations prepare handles only. An eager metadata request on
        // this non-ECS test machine would fail rather than preparing a handle.
        binding.resolve_access("s3://bucket/allowed/one").unwrap();
        binding.resolve_access("s3a://bucket/allowed/two").unwrap();
        let metrics = binding.resources.storage_authority_registry().metrics();
        assert_eq!(metrics.misses, 1);
        assert_eq!(metrics.hits, 1);
    }

    #[test]
    fn node_local_binding_refuses_a_sibling_before_operator_or_metadata_access() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let binding = binding(&runtime);
        assert!(
            binding
                .resolve_access("s3://bucket/allowed-sibling/data")
                .is_err()
        );
        assert_eq!(
            binding
                .resources
                .storage_authority_registry()
                .metrics()
                .misses,
            0
        );
    }
}

#[cfg(test)]
mod deployment_tests {
    use super::*;
    use crate::catalog_config::{
        IcebergEcsStorageScopes, IcebergS3DeploymentInput, prepare_s3_deployment,
    };
    use crate::rest_protocol::test_server::{Reply, Script, TestServer};
    use novarocks_connector_types::{CatalogHandle, CatalogName, CatalogVersion};
    use novarocks_fs::{
        AliyunEcsStorageScope, FileCancellation, TokioFileIoRuntime, TokioFileIoSpawner,
    };

    pub(super) fn template(runtime: &tokio::runtime::Runtime) -> IcebergReadBinding {
        IcebergReadBinding::new(
            None,
            FsAccessResolver::new(),
            Arc::new(TokioFileIoRuntime::new(runtime.handle().clone())),
            novarocks_fs::TokioRefreshExecutor::shared(runtime.handle().clone()),
            Arc::new(TokioFileIoSpawner::new(runtime.handle().clone())),
        )
    }

    pub(super) fn definition(version: u8) -> CatalogProperties {
        CatalogProperties::new(
            CatalogHandle::new(
                CatalogName::parse("lake").unwrap(),
                CatalogVersion::from_bytes([version; 32]),
            ),
            ConnectorName::parse("iceberg").unwrap(),
            1,
            vec![],
            vec![],
        )
        .unwrap()
    }

    #[cfg(novarocks_dev_controls)]
    #[test]
    fn development_binding_uses_local_access_and_refuses_object_store_credentials() {
        use novarocks_connector_types::CatalogProperty;

        let runtime = tokio::runtime::Runtime::new().unwrap();
        let resources = template(&runtime).resources;
        let public = definition(1);
        let fixture = crate::testkit::rest_catalog::RestTestCatalog::start();
        let file = format!("{}/t", fixture.warehouse());
        let dynamic = CatalogProperties::new(
            public.handle().clone(),
            public.connector_name().clone(),
            1,
            fixture
                .catalog_properties()
                .iter()
                .map(|(key, value)| CatalogProperty::new(key, value).unwrap())
                .collect(),
            vec![],
        )
        .unwrap();
        for role in [ClusterRole::Coordinator, ClusterRole::Worker] {
            let template = IcebergReadBinding::for_role_resources(resources.clone(), role, true);
            assert!(template.bind_role_deployment(&public, None).is_err());
            let binding = template.bind_catalog(&dynamic).unwrap();
            assert!(binding.bind_catalog(&dynamic).is_ok());
            assert!(binding.bind_catalog(&definition(2)).is_err());
            assert!(
                binding
                    .access_resolution([file.as_str()])
                    .unwrap()
                    .2
                    .is_none()
            );
            assert!(
                binding
                    .access_resolution(["s3://bucket/warehouse/t"])
                    .is_err()
            );
            assert!(
                IcebergReadBinding::for_role_resources(resources.clone(), role, false)
                    .bind_catalog(&dynamic)
                    .is_err()
            );
        }
    }

    pub(super) fn input(role: ClusterRole, endpoint: &str) -> IcebergS3DeploymentInput<'_> {
        IcebergS3DeploymentInput {
            role,
            enabled: true,
            vended: false,
            rest_signing: false,
            endpoint: Some(endpoint),
            region: Some("local-signing-region"),
            path_style_access: Some(true),
            protocol: None,
            auth_type: None,
            iam_role: None,
            role_session_name: None,
            external_id: None,
            sts_endpoint: None,
            sts_region: None,
            access_key: None,
            secret_key: None,
            session_token: None,
            credential_source: None,
            role_name: None,
            ecs_scopes: None,
        }
    }

    #[test]
    fn installed_static_generation_signs_with_its_own_role_material_and_checks_exact_handle() {
        let server =
            TestServer::start(Script::new().on("HEAD", "/bucket/path", Reply::status(200)));
        let endpoint = server.url();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let template = template(&runtime);
        let definition_v1 = definition(1);
        for (role, key) in [
            (ClusterRole::Coordinator, "fe-key"),
            (ClusterRole::Worker, "be-key"),
        ] {
            let mut settings = input(role, &endpoint);
            settings.access_key = Some(key);
            settings.secret_key = Some("private-key");
            settings.session_token = Some("private-session");
            let prepared = prepare_s3_deployment(settings).unwrap().unwrap();
            let binding = template
                .bind_role_deployment(&definition_v1, Some(&prepared))
                .unwrap()
                .bind_catalog(&definition_v1)
                .unwrap();
            assert!(binding.bind_catalog(&definition(2)).is_err());
            assert!(
                binding
                    .object_store_binding_for_location("file:///tmp/lake")
                    .unwrap()
                    .is_none()
            );
            assert!(
                binding
                    .access_resolution(["file:///tmp/lake"])
                    .unwrap()
                    .2
                    .is_none()
            );
            assert!(
                binding
                    .access_resolution(["hdfs://warehouse.example/lake"])
                    .unwrap()
                    .2
                    .is_none()
            );

            let path = "s3://bucket/path";
            let access = binding.resolve_access(path).unwrap();
            let read = binding
                .file_read_context(
                    FileCancellation::new(),
                    Instant::now() + Duration::from_secs(3),
                )
                .unwrap();
            binding.file_size(path, &access, &read).unwrap();
        }
        let sent = server.requests_to("HEAD", "/bucket/path");
        assert_eq!(sent.len(), 2);
        assert!(
            sent[0]
                .header("authorization")
                .unwrap()
                .contains("Credential=fe-key/")
        );
        assert!(
            sent[1]
                .header("authorization")
                .unwrap()
                .contains("Credential=be-key/")
        );
        for request in sent {
            assert_eq!(
                request.header("x-amz-security-token"),
                Some("private-session")
            );
            assert!(
                request
                    .header("authorization")
                    .unwrap()
                    .contains("/local-signing-region/s3/")
            );
        }
    }

    #[test]
    fn installed_ecs_generation_uses_only_its_frozen_role_scope() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let template = template(&runtime);
        let scopes = IcebergEcsStorageScopes {
            metadata: AliyunEcsStorageScope::try_new(&["s3://bucket/metadata/".to_owned()])
                .unwrap(),
            data: AliyunEcsStorageScope::try_new(&["s3://bucket/data/".to_owned()]).unwrap(),
        };
        for (role, allowed, refused) in [
            (
                ClusterRole::Coordinator,
                "s3://bucket/metadata/a",
                "s3://bucket/data/a",
            ),
            (
                ClusterRole::Worker,
                "s3://bucket/data/a",
                "s3://bucket/metadata/a",
            ),
        ] {
            let mut settings = input(role, "http://127.0.0.1:9");
            settings.credential_source = Some("aliyun-ecs-ram-role");
            settings.role_name = Some("catalog-role");
            settings.ecs_scopes = Some(&scopes);
            let prepared = prepare_s3_deployment(settings).unwrap().unwrap();
            let binding = template
                .bind_role_deployment(&definition(1), Some(&prepared))
                .unwrap();
            assert!(binding.access_resolution([allowed]).unwrap().2.is_some());
            let denied = binding.access_resolution([refused]).unwrap_err();
            assert!(denied.message().contains("scope"));
        }
    }
}
