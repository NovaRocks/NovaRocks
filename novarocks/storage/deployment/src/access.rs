// SPDX-License-Identifier: Apache-2.0

//! Bind a catalog installation to a concrete object before consulting the
//! role's provider pool. Each new location receives its own authorization.

use super::{S3Deployment, S3DeploymentAuthority as Authority};
use novarocks_cluster_types::ClusterRole;
use novarocks_connector_api::connector::ConnectorRequestContext;
use novarocks_connector_types::{CatalogCredentialPurpose, CatalogHandle, StorageAccessDomainId};
use novarocks_fs::{
    AuthorityCapabilityPath, AwsSigningProvider, BoundFile, EcsStorageIdentity, FileCancellation,
    FileError, FileIdentity, FileResult, FsAccessHandle, FsAccessResources, FsListStream, FsScheme,
    ObjectStoreAccessContext, ObjectStoreEndpointConfig, StaticObjectStoreIdentity,
    StorageAuthorityId,
};
use novarocks_scalar_types::CanonicalFactWriter;
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Instant};

#[derive(Clone)]
pub enum S3Material {
    Aws(Arc<dyn AwsSigningProvider>),
    Anonymous,
    Static(StaticObjectStoreIdentity),
    Ecs(EcsStorageIdentity),
}

impl S3Deployment {
    pub fn material(&self) -> FileResult<S3Material> {
        Ok(match self.authority() {
            Authority::DefaultChain | Authority::WebIdentity | Authority::AssumeRole { .. } => {
                S3Material::Aws(
                    self.aws.clone().ok_or_else(|| {
                        FileError::invalid("AWS storage identity is not installed")
                    })?,
                )
            }
            Authority::Anonymous => S3Material::Anonymous,
            Authority::Static(keys) => {
                S3Material::Static(StaticObjectStoreIdentity::new(keys.clone()))
            }
            Authority::Ecs(source) => S3Material::Ecs(EcsStorageIdentity::new(source.clone())),
            Authority::Vended | Authority::Unbound => {
                return Err(FileError::invalid("no role-local storage signing source"));
            }
        })
    }

    /// For ordinary files. A table format with vended credentials must
    /// supply its own grant and cannot use this binding.
    pub fn bind_reads(
        &self,
        owner: CatalogHandle,
        resources: FsAccessResources,
    ) -> FileResult<RoleStorage> {
        Ok(RoleStorage {
            owner,
            resources,
            endpoint: self.endpoint_config()?,
            material: self.material()?,
            purpose: match self.role() {
                ClusterRole::Coordinator => CatalogCredentialPurpose::ObjectStoreMetadata,
                ClusterRole::Worker => CatalogCredentialPurpose::ObjectStoreData,
            },
            cross_region_access: self
                .cross_region_access
                .then_some(self.endpoint().is_some()),
        })
    }
}

impl S3Material {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Aws(_) => "aws",
            Self::Anonymous => "anonymous",
            Self::Static(_) => "static",
            Self::Ecs(_) => "ecs",
        }
    }
    pub fn access<'a>(
        &self,
        resources: &'a FsAccessResources,
        owner: &CatalogHandle,
        purpose: CatalogCredentialPurpose,
        endpoint: &ObjectStoreEndpointConfig,
        locations: &[String],
    ) -> FileResult<ObjectStoreAccessContext<'a>> {
        let pool = resources.object_store_provider_pool();
        Ok(match self {
            Self::Aws(provider) => ObjectStoreAccessContext::for_aws(
                endpoint.clone(),
                owner.clone(),
                provider.clone(),
                pool,
            ),
            Self::Anonymous => {
                ObjectStoreAccessContext::for_anonymous_s3(endpoint.clone(), owner.clone(), pool)
            }
            Self::Static(identity) => ObjectStoreAccessContext::for_deployment_static(
                endpoint.clone(),
                owner.clone(),
                identity.clone(),
                pool,
            ),
            Self::Ecs(identity) => {
                let definition = identity.config();
                let scope = definition.scope_for_locations(locations)?;
                let id = StorageAuthorityId::new(
                    owner.clone(),
                    scope,
                    AuthorityCapabilityPath::DeploymentEcs {
                        purpose,
                        identity: identity.clone(),
                    },
                );
                let authority =
                    resources
                        .storage_authority_registry()
                        .authority(&id, Instant::now(), || {
                            (
                                definition.material_source(resources.file_runtime().clone()),
                                None,
                            )
                        });
                ObjectStoreAccessContext::for_authority(endpoint.clone(), authority, pool)
            }
        })
    }
}

/// Local to one catalog installation. Only the caller's concrete file facts
/// travel to another role. The recipient binds those facts independently.
#[derive(Clone)]
pub struct RoleStorage {
    owner: CatalogHandle,
    resources: FsAccessResources,
    endpoint: ObjectStoreEndpointConfig,
    material: S3Material,
    purpose: CatalogCredentialPurpose,
    cross_region_access: Option<bool>,
}

impl RoleStorage {
    /// A worker reads through the range service for the exact admitted scan.
    pub fn scan_context(
        &self,
        request: &ConnectorRequestContext,
        service: &Arc<novarocks_fs::FileRangeService>,
        turn: novarocks_fs::FileReadTurn,
    ) -> FileResult<novarocks_fs::FileReadContext> {
        let binding = request
            .scan_binding()
            .ok_or_else(|| FileError::invalid("Missing execution source for object scan"))?;
        let scope = novarocks_fs::FileRangeScope::from_connector(&binding.range_scope());
        Ok(novarocks_fs::FileReadContext {
            turn: Some(turn),
            cancellation: FileCancellation::from_connector_request(request),
            deadline: Some(request.deadline()),
            runtime: self.resources.file_runtime().clone(),
            io_spawner: self.resources.file_io_spawner().clone(),
            range: Some(service.bind(
                scope,
                binding.observation().clone(),
                binding.delivery().clone(),
            )),
        })
    }

    async fn resolve(
        &self,
        request: &ConnectorRequestContext,
        location: &str,
        cancellation: &FileCancellation,
    ) -> FileResult<FsAccessHandle> {
        cancellation.check()?;
        let resolver = self.resources.access_resolver();
        let parsed = resolver.parse_location(location)?;
        if parsed.scheme() != FsScheme::ObjectStore {
            return Err(FileError::unsupported(
                "role storage requires an object-store location",
            ));
        }
        let locations = [location.to_owned()];
        let context = self.material.access(
            &self.resources,
            &self.owner,
            self.purpose,
            &self.endpoint,
            &locations,
        )?;
        let mut domain = CanonicalFactWriter::new("novarocks.storage.role-read", 1);
        domain.text(self.owner.catalog_name().as_str());
        domain.bytes(self.owner.version().as_bytes());
        domain.text(self.material.kind());
        domain.u32(u32::from(
            self.purpose == CatalogCredentialPurpose::ObjectStoreMetadata,
        ));
        domain.text(parsed.uri_scheme().expect("object-store scheme"));
        domain.text(parsed.authority().expect("object-store bucket"));
        let domain = StorageAccessDomainId::from_bytes(Sha256::digest(domain.finish()).into());
        let handle = resolver
            .resolve_location_async(domain, location, Some(context), cancellation)
            .await?;
        let handle = match self.cross_region_access {
            Some(fixed_endpoint) => handle.with_s3_cross_region_reads(fixed_endpoint),
            None => handle,
        };
        Ok(handle.with_request_context(request.clone()))
    }

    pub async fn list(
        &self,
        request: &ConnectorRequestContext,
        location: &str,
        recursive: bool,
        cancellation: &FileCancellation,
    ) -> FileResult<FsListStream> {
        let access = self.resolve(request, location, cancellation).await?;
        access
            .list_location(location, recursive, cancellation)
            .await
    }

    /// An empty object prefix does not establish that a directory is absent.
    /// Check the underlying namespace independently of connector file filters.
    pub async fn directory_exists(
        &self,
        request: &ConnectorRequestContext,
        location: &str,
        cancellation: &FileCancellation,
    ) -> FileResult<Option<bool>> {
        use futures::TryStreamExt;
        cancellation.check()?;
        if novarocks_fs::FsLocation::parse(location)?.path().is_empty() {
            return Ok(Some(true));
        }
        let mut entries = self.list(request, location, true, cancellation).await?;
        Ok(entries.try_next().await?.map(|_| true))
    }

    pub async fn open(
        &self,
        request: &ConnectorRequestContext,
        identity: FileIdentity,
        cancellation: &FileCancellation,
    ) -> FileResult<BoundFile> {
        let location = identity.path().to_owned();
        let handle = self.resolve(request, &location, cancellation).await?;
        handle.bind_location(location, identity)
    }
}
