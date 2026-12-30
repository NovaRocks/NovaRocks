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

//! Partition original locations without opening a client or acquiring credentials.

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::Path;

use novarocks_connector_api::connector::{
    CredentialLeaseId, CredentialRenewalPath, ResolvedVendedS3Access,
    VendedS3InProcessAcquisitionIdentity,
};
use novarocks_connector_types::{
    ConnectorError, StorageAccessDomainId, StorageCredentialScopePrefix, VendedS3SeedGrantId,
};
use novarocks_fs::FsScheme;

use super::{DeploymentS3Material, IcebergReadBinding, IcebergStorageAccess, file_error, invalid};

pub(crate) struct AccessGroups {
    pub(crate) groups: Vec<Vec<String>>,
    pub(crate) unresolved: Vec<(String, ConnectorError)>,
}

// A binding fixes the object-store endpoint. HDFS authority includes the user.
#[derive(Eq, Hash, PartialEq)]
enum AccessTarget {
    Local(Option<OsString>),
    Hdfs(String),
    ObjectStore(String, Credential),
}

#[derive(Eq, Hash, PartialEq)]
enum Credential {
    /// One catalog-wide source is installed for this entire binding.
    Catalog,
    Ecs(StorageCredentialScopePrefix),
    Vended(Box<VendedSelection>),
}

/// Keep only the non-secret selection identity. Full-group resolution must
/// agree on exactly the same fields before it can share the first operator.
#[derive(Eq, Hash, PartialEq)]
pub(super) struct VendedSelection {
    binding: novarocks_connector_api::connector::CredentialSetBinding,
    domain: StorageAccessDomainId,
    lease: CredentialLeaseId,
    epoch: u64,
    prefix: novarocks_connector_types::StorageCredentialScope,
    renewal: Option<CredentialRenewalPath>,
    grant: Option<VendedS3SeedGrantId>,
    provider: Option<VendedS3InProcessAcquisitionIdentity>,
}

pub(super) fn vended_selection(access: &ResolvedVendedS3Access) -> VendedSelection {
    VendedSelection {
        binding: access.binding(),
        domain: access.storage_access_domain_id(),
        lease: access.lease_id(),
        epoch: access.epoch(),
        prefix: access.matched_prefix().clone(),
        renewal: access.renewal_path().cloned(),
        grant: access.seed_grant(),
        provider: access.provider().map(|source| source.identity().clone()),
    }
}

impl IcebergReadBinding {
    /// Keep both first-seen group order and original order within each group.
    pub(crate) fn group_by_access(&self, locations: Vec<String>) -> AccessGroups {
        let mut indices = HashMap::new();
        let mut groups: Vec<Vec<String>> = Vec::new();
        let mut unresolved = Vec::new();
        for location in locations {
            match self.access_target(&location) {
                Ok(target) => {
                    let index = indices.entry(target).or_insert_with(|| {
                        groups.push(Vec::new());
                        groups.len() - 1
                    });
                    groups[*index].push(location);
                }
                Err(error) => unresolved.push((location, error)),
            }
        }
        AccessGroups { groups, unresolved }
    }

    fn access_target(&self, location: &String) -> Result<AccessTarget, ConnectorError> {
        let parsed = self
            .resources
            .access_resolver()
            .parse_location(location)
            .map_err(file_error)?;
        match parsed.scheme() {
            FsScheme::Local => {
                // Local resolution needs a common directory. Absolute paths share
                // the filesystem root, relative paths share their first directory.
                let root = Path::new(parsed.path())
                    .parent()
                    .and_then(|path| path.iter().next())
                    .map(OsString::from);
                Ok(AccessTarget::Local(root))
            }
            FsScheme::Hdfs => Ok(AccessTarget::Hdfs(
                parsed
                    .authority()
                    .ok_or_else(|| invalid("Iceberg HDFS location missing authority"))?
                    .to_owned(),
            )),
            FsScheme::ObjectStore => {
                let bucket = parsed
                    .authority()
                    .ok_or_else(|| invalid("Iceberg object-store location missing bucket"))?;
                let single = std::slice::from_ref(location);
                let credential = match &self.storage_access {
                    Some(
                        IcebergStorageAccess::StaticObjectStore { .. }
                        | IcebergStorageAccess::DeploymentObjectStore {
                            material:
                                DeploymentS3Material::Static(_)
                                | DeploymentS3Material::Aws(_)
                                | DeploymentS3Material::Anonymous,
                            ..
                        },
                    ) => Credential::Catalog,
                    Some(IcebergStorageAccess::DeploymentObjectStore {
                        material: DeploymentS3Material::Ecs(definition),
                        ..
                    }) => {
                        Credential::Ecs(definition.scope_for_locations(single).map_err(file_error)?)
                    }
                    Some(IcebergStorageAccess::NodeLocalObjectStore {
                        credential_reference,
                        ..
                    }) => {
                        let definition = self.node_local_definition(credential_reference)?;
                        Credential::Ecs(definition.scope_for_locations(single).map_err(file_error)?)
                    }
                    Some(IcebergStorageAccess::VendedObjectStore { owner, .. }) => {
                        let selected = self.resolve_vended_location(owner, location)?;
                        Credential::Vended(Box::new(vended_selection(&selected)))
                    }
                    Some(IcebergStorageAccess::Uncredentialed { .. }) | None => {
                        return Err(invalid(
                            "Iceberg object-store location has no admitted exact credential binding",
                        ));
                    }
                };
                Ok(AccessTarget::ObjectStore(bucket.to_owned(), credential))
            }
        }
    }
}

#[cfg(test)]
mod tests;
