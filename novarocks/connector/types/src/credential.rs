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

//! Secret-free catalog credential identity and storage authorization domains.
//!
//! Credential values are deliberately absent from this module. Catalog desired
//! state and RPC wire contracts may carry these bounded identities, while
//! role-local composition remains the only owner of long-lived secret material.

use std::sync::Arc;

use sha2::{Digest, Sha256};

use super::{CatalogHandle, CatalogName, ConnectorError, ConnectorErrorKind, ConnectorName};

pub const MAX_CATALOG_CREDENTIAL_REFERENCE_BYTES: usize = 128;
pub const MAX_CATALOG_CREDENTIAL_BINDINGS: usize = 16;
pub const MAX_CATALOG_NON_SECRET_PROPERTIES: usize = 128;
pub const MAX_CATALOG_NON_SECRET_PROPERTY_KEY_BYTES: usize = 256;
pub const MAX_CATALOG_NON_SECRET_PROPERTY_VALUE_BYTES: usize = 4 * 1024;
const MAX_DEPLOYMENT_LOCATION_BYTES: usize = 2 * 1024;

const CREDENTIAL_BINDING_DOMAIN: &[u8] = b"novarocks.catalog.credential.bindings.v1\0";
const STORAGE_ACCESS_DOMAIN: &[u8] = b"novarocks.storage.access-domain.v2\0";

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CatalogCredentialPurpose {
    /// Coordinator access to a connector's catalog control API.
    CatalogControl,
    /// Backend access to table data for one execution attempt.
    ObjectStoreData,
    /// Coordinator access to metadata, manifests, and statistics files.
    ObjectStoreMetadata,
    /// The catalog identity an execution node holds for the sole purpose of
    /// obtaining data credentials.
    ///
    /// Deliberately a purpose of its own rather than `CatalogControl` with a
    /// backend consumer, for three reasons (CAD-1 D1):
    ///
    /// * the semantics differ — an execution node is not granted control-plane
    ///   access, it is granted the ability to exchange its identity for data
    ///   credentials;
    /// * `canonicalize_catalog_credential_bindings` rejects a repeated purpose,
    ///   so one catalog definition cannot carry two `CatalogControl` bindings,
    ///   and the coordinator and the execution node must hold different
    ///   references;
    /// * it lets the catalog-set projection keep refusing `CatalogControl` to
    ///   an execution node outright, so "an execution node holds no catalog
    ///   control identity" stays literally true.
    DataCredentialVending,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CredentialConsumerRole {
    Coordinator,
    Worker,
    CoordinatorAndWorker,
}

/// Immutable operator-managed identity for one role-local secret value.
///
/// The generation is part of catalog identity. Replacing the value behind the
/// same `(name, generation)` is a deployment contract violation.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct StaticCredentialReference {
    name: Arc<str>,
    generation: Arc<str>,
}

impl StaticCredentialReference {
    pub fn try_new(name: &str, generation: &str) -> Result<Self, ConnectorError> {
        Ok(Self {
            name: parse_reference_component("catalog credential name", name)?,
            generation: parse_reference_component("catalog credential generation", generation)?,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn generation(&self) -> &str {
        &self.generation
    }
}

/// Immutable deployment identity for a role-local renewable credential source.
///
/// The source definition is fixed for this generation. Material obtained from
/// that source may rotate without changing the catalog identity.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct NodeLocalCredentialReference {
    name: Arc<str>,
    generation: Arc<str>,
}

impl NodeLocalCredentialReference {
    pub fn try_new(name: &str, generation: &str) -> Result<Self, ConnectorError> {
        Ok(Self {
            name: parse_reference_component("node-local credential name", name)?,
            generation: parse_reference_component("node-local credential generation", generation)?,
        })
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn generation(&self) -> &str {
        &self.generation
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CatalogCredentialMode {
    Static(StaticCredentialReference),
    Vended,
    NodeLocal(NodeLocalCredentialReference),
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CatalogCredentialBinding {
    purpose: CatalogCredentialPurpose,
    consumer_role: CredentialConsumerRole,
    mode: CatalogCredentialMode,
}

impl CatalogCredentialBinding {
    pub fn try_new(
        purpose: CatalogCredentialPurpose,
        consumer_role: CredentialConsumerRole,
        mode: CatalogCredentialMode,
    ) -> Result<Self, ConnectorError> {
        let valid = matches!(
            (&purpose, &consumer_role, &mode),
            (
                CatalogCredentialPurpose::CatalogControl,
                CredentialConsumerRole::Coordinator,
                CatalogCredentialMode::Static(_)
            ) | (
                CatalogCredentialPurpose::ObjectStoreData,
                CredentialConsumerRole::Worker,
                CatalogCredentialMode::Static(_)
                    | CatalogCredentialMode::Vended
                    | CatalogCredentialMode::NodeLocal(_)
            ) | (
                CatalogCredentialPurpose::ObjectStoreMetadata,
                CredentialConsumerRole::Coordinator,
                CatalogCredentialMode::Static(_) | CatalogCredentialMode::NodeLocal(_)
            ) | (
                // Static only: this is a deployment-configured principal, not
                // something a catalog vends.
                CatalogCredentialPurpose::DataCredentialVending,
                CredentialConsumerRole::Worker,
                CatalogCredentialMode::Static(_)
            )
        );
        if !valid {
            return Err(invalid(
                "catalog credential purpose, role, and mode combination",
            ));
        }
        Ok(Self {
            purpose,
            consumer_role,
            mode,
        })
    }

    pub const fn purpose(&self) -> CatalogCredentialPurpose {
        self.purpose
    }

    pub const fn consumer_role(&self) -> CredentialConsumerRole {
        self.consumer_role
    }

    pub const fn mode(&self) -> &CatalogCredentialMode {
        &self.mode
    }

    pub fn static_reference(&self) -> Option<&StaticCredentialReference> {
        match &self.mode {
            CatalogCredentialMode::Static(reference) => Some(reference),
            CatalogCredentialMode::Vended | CatalogCredentialMode::NodeLocal(_) => None,
        }
    }

    pub fn node_local_reference(&self) -> Option<&NodeLocalCredentialReference> {
        match &self.mode {
            CatalogCredentialMode::NodeLocal(reference) => Some(reference),
            CatalogCredentialMode::Static(_) | CatalogCredentialMode::Vended => None,
        }
    }
}

/// Validate a complete binding set and return its unique canonical order.
pub fn canonicalize_catalog_credential_bindings(
    mut bindings: Vec<CatalogCredentialBinding>,
) -> Result<Vec<CatalogCredentialBinding>, ConnectorError> {
    if bindings.len() > MAX_CATALOG_CREDENTIAL_BINDINGS {
        return Err(exhausted("catalog credential binding set"));
    }
    bindings.sort();
    if bindings
        .windows(2)
        .any(|pair| pair[0].purpose == pair[1].purpose)
    {
        return Err(invalid("duplicate catalog credential purpose"));
    }
    reject_shared_control_and_vending_reference(&bindings)?;
    Ok(bindings)
}

/// The coordinator and the execution node must not authenticate as the same
/// principal (CAD-1 D9).
///
/// Distinct purposes already make them distinct *bindings*, so the only way
/// left to collapse them is to point both at the same named static reference at
/// the same generation. Rejecting that here keeps least privilege fail-closed:
/// without it the whole identity split degrades silently at deployment time
/// into "every node holds the coordinator's authority", and nothing complains.
fn reject_shared_control_and_vending_reference(
    bindings: &[CatalogCredentialBinding],
) -> Result<(), ConnectorError> {
    let reference_for = |purpose: CatalogCredentialPurpose| {
        bindings
            .iter()
            .find(|binding| binding.purpose == purpose)
            .and_then(CatalogCredentialBinding::static_reference)
    };
    let control = reference_for(CatalogCredentialPurpose::CatalogControl);
    let vending = reference_for(CatalogCredentialPurpose::DataCredentialVending);
    if let (Some(control), Some(vending)) = (control, vending)
        && control == vending
    {
        return Err(invalid(
            "catalog control and data-credential-vending bindings must not name the same credential",
        ));
    }
    Ok(())
}

/// Stable bytes for catalog definition/version hashing and persistence fixtures.
pub fn canonical_catalog_credential_binding_bytes(
    bindings: &[CatalogCredentialBinding],
) -> Result<Vec<u8>, ConnectorError> {
    let bindings = canonicalize_catalog_credential_bindings(bindings.to_vec())?;
    let mut output = Vec::with_capacity(CREDENTIAL_BINDING_DOMAIN.len() + bindings.len() * 32);
    output.extend_from_slice(CREDENTIAL_BINDING_DOMAIN);
    put_count(&mut output, bindings.len());
    for binding in bindings {
        output.push(match binding.purpose {
            CatalogCredentialPurpose::CatalogControl => 0,
            CatalogCredentialPurpose::ObjectStoreData => 1,
            CatalogCredentialPurpose::ObjectStoreMetadata => 2,
            CatalogCredentialPurpose::DataCredentialVending => 3,
        });
        output.push(match binding.consumer_role {
            CredentialConsumerRole::Coordinator => 0,
            CredentialConsumerRole::Worker => 1,
            CredentialConsumerRole::CoordinatorAndWorker => 2,
        });
        match binding.mode {
            CatalogCredentialMode::Static(reference) => {
                output.push(0);
                put_bytes(&mut output, reference.name.as_bytes());
                put_bytes(&mut output, reference.generation.as_bytes());
            }
            CatalogCredentialMode::Vended => output.push(1),
            CatalogCredentialMode::NodeLocal(reference) => {
                output.push(2);
                put_bytes(&mut output, reference.name.as_bytes());
                put_bytes(&mut output, reference.generation.as_bytes());
            }
        }
    }
    Ok(output)
}

/// Connector-declared catalog property that is safe to persist and hash.
///
/// The constructor deliberately accepts string slices rather than a generic
/// string conversion, so redacted secret wrappers cannot be passed by accident.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CatalogNonSecretProperty {
    key: Arc<str>,
    value: Arc<str>,
}

impl CatalogNonSecretProperty {
    pub fn try_new(key: &str, value: &str) -> Result<Self, ConnectorError> {
        if !is_property_key(key) || is_sensitive_property_key(key) {
            return Err(invalid("catalog non-secret property key"));
        }
        if value.is_empty() || value.len() > MAX_CATALOG_NON_SECRET_PROPERTY_VALUE_BYTES {
            return Err(invalid("catalog non-secret property value"));
        }
        if let Ok(url) = url::Url::parse(value)
            && (!url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some())
        {
            return Err(invalid("catalog non-secret property URL"));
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

/// One access to one table within an execution attempt. Clones refer to the
/// original set. A new observation without proven equivalence gets a new id.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct CredentialSetId([u8; 16]);

impl CredentialSetId {
    pub fn new() -> Self {
        Self(uuid::Uuid::now_v7().into_bytes())
    }

    pub const fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 16] {
        &self.0
    }
}

impl Default for CredentialSetId {
    fn default() -> Self {
        Self::new()
    }
}

/// A catalog-supplied S3 prefix. Keep the original spelling for ranking,
/// announcement and subsequent refresh of the selected entry.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct DelegatedStoragePrefix(Arc<str>);

/// The default for a table and an explicit scheme-only entry are distinct.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum StorageCredentialScope {
    Root,
    Prefix(DelegatedStoragePrefix),
}

impl StorageCredentialScope {
    pub fn try_from_prefix(value: &str) -> Result<Self, ConnectorError> {
        let Some((scheme, rest)) = value.split_once("://") else {
            return Err(invalid("storage credential prefix"));
        };
        let authority = rest.split('/').next().unwrap_or_default();
        if !matches!(scheme, "s3" | "s3a" | "s3n")
            || authority.contains(['@', ':'])
            || value.contains(['?', '#', '\\'])
            || value.bytes().any(|byte| byte.is_ascii_control())
        {
            return Err(invalid("storage credential prefix"));
        }
        Ok(Self::Prefix(DelegatedStoragePrefix(Arc::from(value))))
    }

    pub fn prefix(&self) -> Option<&str> {
        match self {
            Self::Root => None,
            Self::Prefix(prefix) => Some(&prefix.0),
        }
    }

    fn match_length(&self, location: &str) -> Option<usize> {
        let Some(original) = self.prefix() else {
            return Some(0);
        };
        // Iceberg LocationUtil.stripTrailingSlash stops at the scheme delimiter.
        let mut candidate = original;
        while candidate.ends_with('/') && !candidate.ends_with("://") {
            candidate = &candidate[..candidate.len() - 1];
        }
        location
            .starts_with(candidate)
            .then(|| original.encode_utf16().count())
    }

    fn hash_into(&self, digest: &mut Sha256) {
        match self.prefix() {
            None => digest.update([0]),
            Some(raw) => {
                digest.update([1]);
                digest.update((raw.len() as u64).to_le_bytes());
                digest.update(raw.as_bytes());
            }
        }
    }
}

impl From<StorageCredentialScopePrefix> for StorageCredentialScope {
    fn from(prefix: StorageCredentialScopePrefix) -> Self {
        Self::Prefix(DelegatedStoragePrefix(prefix.0))
    }
}

/// Select within one already-bound set. Rank with Java String.length, then
/// preserve the original encounter order even across separate announcements.
/// Availability, expiry and refresh are evaluated only for the chosen item.
pub fn select_s3_scope<'a, T>(
    location: &str,
    candidates: impl IntoIterator<Item = (&'a StorageCredentialScope, u64, T)>,
) -> Option<T> {
    if !location.starts_with("s3://")
        && !location.starts_with("s3a://")
        && !location.starts_with("s3n://")
    {
        return None;
    }
    let mut best = None;
    let mut rank = None;
    for (scope, ordinal, value) in candidates {
        if let Some(length) = scope.match_length(location) {
            let key = (length, std::cmp::Reverse(ordinal));
            if rank.is_none_or(|current| key > current) {
                rank = Some(key);
                best = Some(value);
            }
        }
    }
    best
}

/// Normalized deployment prefix used by node-local storage configuration.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct StorageCredentialScopePrefix(Arc<str>);

impl StorageCredentialScopePrefix {
    pub fn try_from_normalized(value: &str) -> Result<Self, ConnectorError> {
        if value.is_empty()
            || value.len() > MAX_DEPLOYMENT_LOCATION_BYTES
            || !value.is_ascii()
            || value.bytes().any(|byte| byte.is_ascii_whitespace())
            || value
                .bytes()
                .any(|byte| matches!(byte, b'?' | b'#' | b'\\'))
        {
            return Err(invalid("normalized storage credential scope prefix"));
        }
        let parsed = url::Url::parse(value)
            .map_err(|_| invalid("normalized storage credential scope prefix"))?;
        if parsed.scheme() != "s3"
            || parsed.host_str().is_none_or(str::is_empty)
            || !parsed.username().is_empty()
            || parsed.password().is_some()
            || parsed.port().is_some()
            || parsed.query().is_some()
            || parsed.fragment().is_some()
            || parsed.as_str() != value
        {
            return Err(invalid("normalized storage credential scope prefix"));
        }
        Ok(Self(Arc::from(value)))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Complete, source-neutral input for one stable storage authorization domain.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogStorageAccessDomainInput {
    connector_name: ConnectorName,
    catalog_name: CatalogName,
    config_format_version: u32,
    non_secret_properties: Vec<CatalogNonSecretProperty>,
    storage_scope: StorageAccessScope,
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum CatalogUncredentialedStorageKind {
    Local,
    Hdfs,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum StorageAccessScope {
    Static {
        purpose: CatalogCredentialPurpose,
        consumer_role: CredentialConsumerRole,
        reference: StaticCredentialReference,
    },
    Vended {
        purpose: CatalogCredentialPurpose,
        consumer_role: CredentialConsumerRole,
        set_id: CredentialSetId,
        prefixes: Vec<StorageCredentialScope>,
    },
    DeploymentVended {
        version: super::CatalogVersion,
        set_id: CredentialSetId,
        prefix: StorageCredentialScope,
    },
    NodeLocal {
        purpose: CatalogCredentialPurpose,
        consumer_role: CredentialConsumerRole,
        reference: NodeLocalCredentialReference,
    },
    Uncredentialed {
        kind: CatalogUncredentialedStorageKind,
        authority: Option<Arc<str>>,
    },
}

impl CatalogStorageAccessDomainInput {
    pub fn try_new(
        connector_name: ConnectorName,
        catalog_name: CatalogName,
        config_format_version: u32,
        non_secret_properties: Vec<CatalogNonSecretProperty>,
        storage_binding: CatalogCredentialBinding,
        vended: Option<(CredentialSetId, Vec<StorageCredentialScope>)>,
    ) -> Result<Self, ConnectorError> {
        if !matches!(
            (storage_binding.purpose, storage_binding.consumer_role),
            (
                CatalogCredentialPurpose::ObjectStoreData,
                CredentialConsumerRole::Worker
            ) | (
                CatalogCredentialPurpose::ObjectStoreMetadata,
                CredentialConsumerRole::Coordinator
            )
        ) {
            return Err(invalid("storage credential binding"));
        }
        let purpose = storage_binding.purpose;
        let consumer_role = storage_binding.consumer_role;
        let storage_scope = match storage_binding.mode {
            CatalogCredentialMode::Static(reference) if vended.is_none() => {
                StorageAccessScope::Static {
                    purpose,
                    consumer_role,
                    reference,
                }
            }
            CatalogCredentialMode::NodeLocal(reference) if vended.is_none() => {
                StorageAccessScope::NodeLocal {
                    purpose,
                    consumer_role,
                    reference,
                }
            }
            CatalogCredentialMode::Vended => {
                let (set_id, prefixes) = vended
                    .filter(|(_, scopes)| !scopes.is_empty())
                    .ok_or_else(|| invalid("vended storage binding without scope"))?;
                let mut seen = std::collections::HashSet::new();
                if prefixes.iter().any(|prefix| !seen.insert(prefix)) {
                    return Err(invalid("duplicate storage credential scope"));
                }
                StorageAccessScope::Vended {
                    purpose,
                    consumer_role,
                    set_id,
                    prefixes,
                }
            }
            CatalogCredentialMode::Static(_) => {
                return Err(invalid("static storage binding with vended prefix scope"));
            }
            CatalogCredentialMode::NodeLocal(_) => {
                return Err(invalid(
                    "node-local storage binding with vended prefix scope",
                ));
            }
        };

        let mut input = Self::try_new_common(
            connector_name,
            catalog_name,
            config_format_version,
            non_secret_properties,
        )?;
        input.storage_scope = storage_scope;
        Ok(input)
    }

    pub fn try_new_uncredentialed(
        connector_name: ConnectorName,
        catalog_name: CatalogName,
        config_format_version: u32,
        non_secret_properties: Vec<CatalogNonSecretProperty>,
        kind: CatalogUncredentialedStorageKind,
        authority: Option<&str>,
    ) -> Result<Self, ConnectorError> {
        let authority = authority.map(parse_storage_authority).transpose()?;
        match kind {
            CatalogUncredentialedStorageKind::Local if authority.is_some() => {
                return Err(invalid("local storage authority"));
            }
            CatalogUncredentialedStorageKind::Hdfs if authority.is_none() => {
                return Err(invalid("HDFS storage authority"));
            }
            CatalogUncredentialedStorageKind::Local | CatalogUncredentialedStorageKind::Hdfs => {}
        }
        let mut input = Self::try_new_common(
            connector_name,
            catalog_name,
            config_format_version,
            non_secret_properties,
        )?;
        input.storage_scope = StorageAccessScope::Uncredentialed { kind, authority };
        Ok(input)
    }

    pub fn try_new_deployment_vended(
        connector_name: ConnectorName,
        owner: &CatalogHandle,
        config_format_version: u32,
        set_id: CredentialSetId,
        prefix: StorageCredentialScope,
    ) -> Result<Self, ConnectorError> {
        let mut input = Self::try_new_common(
            connector_name,
            owner.catalog_name().clone(),
            config_format_version,
            vec![],
        )?;
        input.storage_scope = StorageAccessScope::DeploymentVended {
            version: owner.version(),
            set_id,
            prefix,
        };
        Ok(input)
    }

    fn try_new_common(
        connector_name: ConnectorName,
        catalog_name: CatalogName,
        config_format_version: u32,
        mut non_secret_properties: Vec<CatalogNonSecretProperty>,
    ) -> Result<Self, ConnectorError> {
        if config_format_version == 0 {
            return Err(invalid("catalog config format version"));
        }
        if non_secret_properties.len() > MAX_CATALOG_NON_SECRET_PROPERTIES {
            return Err(exhausted("catalog non-secret property set"));
        }
        non_secret_properties.sort();
        if non_secret_properties
            .windows(2)
            .any(|pair| pair[0].key == pair[1].key)
        {
            return Err(invalid("duplicate catalog non-secret property key"));
        }
        Ok(Self {
            connector_name,
            catalog_name,
            config_format_version,
            non_secret_properties,
            storage_scope: StorageAccessScope::Uncredentialed {
                kind: CatalogUncredentialedStorageKind::Local,
                authority: None,
            },
        })
    }

    pub fn derive_access_domain(&self) -> StorageAccessDomainId {
        let mut digest = Sha256::new();
        digest.update(STORAGE_ACCESS_DOMAIN);
        hash_bytes(&mut digest, self.connector_name.as_str().as_bytes());
        hash_bytes(&mut digest, self.catalog_name.as_str().as_bytes());
        digest.update(self.config_format_version.to_le_bytes());
        hash_count(&mut digest, self.non_secret_properties.len());
        for property in &self.non_secret_properties {
            hash_bytes(&mut digest, property.key.as_bytes());
            hash_bytes(&mut digest, property.value.as_bytes());
        }
        match &self.storage_scope {
            StorageAccessScope::Static {
                purpose,
                consumer_role,
                reference,
            } => {
                digest.update([0]);
                digest.update([credential_purpose_discriminant(*purpose)]);
                digest.update([consumer_role_discriminant(*consumer_role)]);
                hash_bytes(&mut digest, reference.name.as_bytes());
                hash_bytes(&mut digest, reference.generation.as_bytes());
            }
            StorageAccessScope::Vended {
                purpose,
                consumer_role,
                set_id,
                prefixes,
            } => {
                digest.update([1]);
                digest.update([credential_purpose_discriminant(*purpose)]);
                digest.update([consumer_role_discriminant(*consumer_role)]);
                digest.update(set_id.as_bytes());
                digest.update((prefixes.len() as u64).to_le_bytes());
                for prefix in prefixes {
                    prefix.hash_into(&mut digest);
                }
            }
            StorageAccessScope::DeploymentVended {
                version,
                set_id,
                prefix,
            } => {
                digest.update([5]);
                hash_bytes(&mut digest, version.as_bytes());
                digest.update(set_id.as_bytes());
                prefix.hash_into(&mut digest);
            }
            StorageAccessScope::NodeLocal {
                purpose,
                consumer_role,
                reference,
            } => {
                digest.update([4]);
                digest.update([credential_purpose_discriminant(*purpose)]);
                digest.update([consumer_role_discriminant(*consumer_role)]);
                hash_bytes(&mut digest, reference.name.as_bytes());
                hash_bytes(&mut digest, reference.generation.as_bytes());
            }
            StorageAccessScope::Uncredentialed { kind, authority } => {
                digest.update([match kind {
                    CatalogUncredentialedStorageKind::Local => 2,
                    CatalogUncredentialedStorageKind::Hdfs => 3,
                }]);
                match authority {
                    Some(authority) => {
                        digest.update([1]);
                        hash_bytes(&mut digest, authority.as_bytes());
                    }
                    None => digest.update([0]),
                }
            }
        }
        StorageAccessDomainId(digest.finalize().into())
    }
}

const fn credential_purpose_discriminant(purpose: CatalogCredentialPurpose) -> u8 {
    match purpose {
        CatalogCredentialPurpose::CatalogControl => 0,
        CatalogCredentialPurpose::ObjectStoreData => 1,
        CatalogCredentialPurpose::ObjectStoreMetadata => 2,
        CatalogCredentialPurpose::DataCredentialVending => 3,
    }
}

const fn consumer_role_discriminant(role: CredentialConsumerRole) -> u8 {
    match role {
        CredentialConsumerRole::Coordinator => 0,
        CredentialConsumerRole::Worker => 1,
        CredentialConsumerRole::CoordinatorAndWorker => 2,
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct StorageAccessDomainId([u8; 32]);

impl StorageAccessDomainId {
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

fn parse_reference_component(subject: &str, value: &str) -> Result<Arc<str>, ConnectorError> {
    let bytes = value.as_bytes();
    if bytes.is_empty()
        || bytes.len() > MAX_CATALOG_CREDENTIAL_REFERENCE_BYTES
        || !bytes[0].is_ascii_lowercase()
        || !bytes[1..].iter().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        })
    {
        return Err(invalid(subject));
    }
    Ok(Arc::from(value))
}

fn is_property_key(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= MAX_CATALOG_NON_SECRET_PROPERTY_KEY_BYTES
        && bytes[0].is_ascii_lowercase()
        && bytes[1..].iter().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        })
}

fn is_sensitive_property_key(value: &str) -> bool {
    let compact = value
        .bytes()
        .filter(u8::is_ascii_alphanumeric)
        .map(char::from)
        .collect::<String>();
    [
        "secret",
        "password",
        "token",
        "credential",
        "accesskey",
        "apikey",
        "privatekey",
    ]
    .iter()
    .any(|marker| compact.contains(marker))
}

fn parse_storage_authority(value: &str) -> Result<Arc<str>, ConnectorError> {
    if value.is_empty()
        || value.len() > MAX_DEPLOYMENT_LOCATION_BYTES
        || !value.is_ascii()
        || value.bytes().any(|byte| byte.is_ascii_whitespace())
        || value
            .bytes()
            .any(|byte| matches!(byte, b'/' | b'?' | b'#' | b'@'))
    {
        return Err(invalid("storage authority"));
    }
    Ok(Arc::from(value.to_ascii_lowercase()))
}

fn put_count(output: &mut Vec<u8>, count: usize) {
    output.extend_from_slice(&(count as u32).to_le_bytes());
}

fn put_bytes(output: &mut Vec<u8>, value: &[u8]) {
    put_count(output, value.len());
    output.extend_from_slice(value);
}

fn hash_count(digest: &mut Sha256, count: usize) {
    digest.update((count as u32).to_le_bytes());
}

fn hash_bytes(digest: &mut Sha256, value: &[u8]) {
    digest.update((value.len() as u32).to_le_bytes());
    digest.update(value);
}

fn invalid(subject: &str) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::InvalidRequest,
        format!("invalid {subject}"),
    )
}

fn exhausted(subject: &str) -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::ResourceExhausted,
        format!("{subject} exceeds configured bounds"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node_local_data_binding(generation: &str) -> CatalogCredentialBinding {
        CatalogCredentialBinding::try_new(
            CatalogCredentialPurpose::ObjectStoreData,
            CredentialConsumerRole::Worker,
            CatalogCredentialMode::NodeLocal(
                NodeLocalCredentialReference::try_new("warehouse-reader", generation).unwrap(),
            ),
        )
        .unwrap()
    }

    #[test]
    fn node_local_source_identity_is_separate_and_role_scoped() {
        let reference = NodeLocalCredentialReference::try_new("warehouse-reader", "blue").unwrap();
        for (purpose, role) in [
            (
                CatalogCredentialPurpose::ObjectStoreData,
                CredentialConsumerRole::Worker,
            ),
            (
                CatalogCredentialPurpose::ObjectStoreMetadata,
                CredentialConsumerRole::Coordinator,
            ),
        ] {
            let binding = CatalogCredentialBinding::try_new(
                purpose,
                role,
                CatalogCredentialMode::NodeLocal(reference.clone()),
            )
            .unwrap();
            assert_eq!(binding.node_local_reference(), Some(&reference));
            assert!(binding.static_reference().is_none());
        }
        for (purpose, role) in [
            (
                CatalogCredentialPurpose::CatalogControl,
                CredentialConsumerRole::Coordinator,
            ),
            (
                CatalogCredentialPurpose::DataCredentialVending,
                CredentialConsumerRole::Worker,
            ),
            (
                CatalogCredentialPurpose::ObjectStoreMetadata,
                CredentialConsumerRole::Worker,
            ),
            (
                CatalogCredentialPurpose::ObjectStoreData,
                CredentialConsumerRole::Coordinator,
            ),
            (
                CatalogCredentialPurpose::ObjectStoreData,
                CredentialConsumerRole::CoordinatorAndWorker,
            ),
        ] {
            assert!(
                CatalogCredentialBinding::try_new(
                    purpose,
                    role,
                    CatalogCredentialMode::NodeLocal(reference.clone()),
                )
                .is_err()
            );
        }
        assert!(NodeLocalCredentialReference::try_new("", "blue").is_err());
        assert!(NodeLocalCredentialReference::try_new("warehouse-reader", "").is_err());
    }

    #[test]
    fn node_local_mode_and_generation_have_distinct_canonical_domains() {
        let node = node_local_data_binding("blue");
        let fixed = static_data_binding("blue");
        let node_bytes =
            canonical_catalog_credential_binding_bytes(std::slice::from_ref(&node)).unwrap();
        let fixed_bytes =
            canonical_catalog_credential_binding_bytes(std::slice::from_ref(&fixed)).unwrap();
        let mode_offset = CREDENTIAL_BINDING_DOMAIN.len() + std::mem::size_of::<u32>() + 2;
        assert_eq!(fixed_bytes[mode_offset], 0);
        assert_eq!(node_bytes[mode_offset], 2);
        assert_ne!(node_bytes, fixed_bytes);
        let domain = |binding| {
            CatalogStorageAccessDomainInput::try_new(
                ConnectorName::parse("iceberg").unwrap(),
                CatalogName::try_from_canonical("analytics").unwrap(),
                3,
                vec![],
                binding,
                None,
            )
            .unwrap()
            .derive_access_domain()
        };
        assert_ne!(domain(node.clone()), domain(fixed));
        assert_ne!(
            domain(node.clone()),
            domain(node_local_data_binding("green"))
        );
        assert!(
            CatalogStorageAccessDomainInput::try_new(
                ConnectorName::parse("iceberg").unwrap(),
                CatalogName::try_from_canonical("analytics").unwrap(),
                3,
                vec![],
                node,
                Some((CredentialSetId::new(), vec![StorageCredentialScope::Root])),
            )
            .is_err()
        );
    }

    fn static_reference(generation: &str) -> StaticCredentialReference {
        StaticCredentialReference::try_new("warehouse-reader", generation).unwrap()
    }

    fn static_data_binding(generation: &str) -> CatalogCredentialBinding {
        CatalogCredentialBinding::try_new(
            CatalogCredentialPurpose::ObjectStoreData,
            CredentialConsumerRole::Worker,
            CatalogCredentialMode::Static(static_reference(generation)),
        )
        .unwrap()
    }

    fn control_binding() -> CatalogCredentialBinding {
        CatalogCredentialBinding::try_new(
            CatalogCredentialPurpose::CatalogControl,
            CredentialConsumerRole::Coordinator,
            CatalogCredentialMode::Static(
                StaticCredentialReference::try_new("rest-control", "blue").unwrap(),
            ),
        )
        .unwrap()
    }

    fn metadata_binding() -> CatalogCredentialBinding {
        CatalogCredentialBinding::try_new(
            CatalogCredentialPurpose::ObjectStoreMetadata,
            CredentialConsumerRole::Coordinator,
            CatalogCredentialMode::Static(
                StaticCredentialReference::try_new("warehouse-metadata", "blue").unwrap(),
            ),
        )
        .unwrap()
    }

    fn access_input(
        generation: &str,
        properties: Vec<CatalogNonSecretProperty>,
    ) -> CatalogStorageAccessDomainInput {
        CatalogStorageAccessDomainInput::try_new(
            ConnectorName::parse("iceberg").unwrap(),
            CatalogName::try_from_canonical("analytics").unwrap(),
            2,
            properties,
            static_data_binding(generation),
            None,
        )
        .unwrap()
    }

    fn named_reference(name: &str) -> StaticCredentialReference {
        StaticCredentialReference::try_new(name, "one").unwrap()
    }

    fn control_binding_named(name: &str) -> CatalogCredentialBinding {
        CatalogCredentialBinding::try_new(
            CatalogCredentialPurpose::CatalogControl,
            CredentialConsumerRole::Coordinator,
            CatalogCredentialMode::Static(named_reference(name)),
        )
        .unwrap()
    }

    fn vending_binding(name: &str) -> CatalogCredentialBinding {
        CatalogCredentialBinding::try_new(
            CatalogCredentialPurpose::DataCredentialVending,
            CredentialConsumerRole::Worker,
            CatalogCredentialMode::Static(named_reference(name)),
        )
        .unwrap()
    }

    #[test]
    fn the_vending_purpose_is_admitted_only_for_a_static_backend_identity() {
        // CAD-1 D1: the execution node's catalog identity is deployment
        // configuration, not something a catalog vends, and it is never held by
        // the coordinator.
        assert!(
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::DataCredentialVending,
                CredentialConsumerRole::Worker,
                CatalogCredentialMode::Static(named_reference("executor")),
            )
            .is_ok()
        );
        for rejected in [
            (
                CredentialConsumerRole::Coordinator,
                CatalogCredentialMode::Static(named_reference("x")),
            ),
            (
                CredentialConsumerRole::Worker,
                CatalogCredentialMode::Vended,
            ),
            (
                CredentialConsumerRole::CoordinatorAndWorker,
                CatalogCredentialMode::Static(named_reference("x")),
            ),
        ] {
            assert!(
                CatalogCredentialBinding::try_new(
                    CatalogCredentialPurpose::DataCredentialVending,
                    rejected.0,
                    rejected.1,
                )
                .is_err()
            );
        }
    }

    #[test]
    fn control_and_vending_must_not_name_the_same_credential() {
        // CAD-1 D9. Distinct purposes already make these distinct bindings, so
        // the only remaining way to collapse the identity split is to point both
        // at one named reference. Left unchecked the split degrades silently at
        // deployment time into "every node holds the coordinator's authority".
        let shared = canonicalize_catalog_credential_bindings(vec![
            control_binding_named("one-principal"),
            vending_binding("one-principal"),
        ]);
        assert!(shared.is_err());

        let separate = canonicalize_catalog_credential_bindings(vec![
            control_binding_named("coordinator"),
            vending_binding("executor"),
        ]);
        assert!(separate.is_ok());
    }

    #[test]
    fn a_vending_binding_alone_is_still_admitted() {
        // A deployment may configure the execution identity before the
        // coordinator's, and the pairwise rule must not turn that into an error.
        assert!(
            canonicalize_catalog_credential_bindings(vec![vending_binding("executor")]).is_ok()
        );
    }

    #[test]
    fn reference_and_binding_matrix_is_closed() {
        for invalid_value in ["", "Upper", "-leading", "x/y"] {
            assert!(StaticCredentialReference::try_new(invalid_value, "one").is_err());
            assert!(StaticCredentialReference::try_new("valid", invalid_value).is_err());
        }
        let oversized = "x".repeat(129);
        assert!(StaticCredentialReference::try_new(&oversized, "one").is_err());
        assert!(StaticCredentialReference::try_new("valid", &oversized).is_err());
        assert!(
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::CatalogControl,
                CredentialConsumerRole::Worker,
                CatalogCredentialMode::Static(static_reference("one")),
            )
            .is_err()
        );
        assert!(
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::CatalogControl,
                CredentialConsumerRole::Coordinator,
                CatalogCredentialMode::Vended,
            )
            .is_err()
        );
        assert!(
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::ObjectStoreData,
                CredentialConsumerRole::Coordinator,
                CatalogCredentialMode::Static(static_reference("one")),
            )
            .is_err()
        );
        assert!(
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::ObjectStoreData,
                CredentialConsumerRole::CoordinatorAndWorker,
                CatalogCredentialMode::Static(static_reference("one")),
            )
            .is_err()
        );
        assert!(
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::ObjectStoreData,
                CredentialConsumerRole::Worker,
                CatalogCredentialMode::Static(static_reference("one")),
            )
            .is_ok()
        );
        assert!(
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::ObjectStoreMetadata,
                CredentialConsumerRole::Coordinator,
                CatalogCredentialMode::Static(static_reference("one")),
            )
            .is_ok()
        );
        assert!(
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::ObjectStoreMetadata,
                CredentialConsumerRole::CoordinatorAndWorker,
                CatalogCredentialMode::Static(static_reference("one")),
            )
            .is_err()
        );
        assert!(
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::ObjectStoreMetadata,
                CredentialConsumerRole::Coordinator,
                CatalogCredentialMode::Vended,
            )
            .is_err()
        );
    }

    #[test]
    fn whole_binding_set_is_bounded_unique_and_order_independent() {
        let control = control_binding();
        let data = static_data_binding("blue");
        let left =
            canonical_catalog_credential_binding_bytes(&[data.clone(), control.clone()]).unwrap();
        let right =
            canonical_catalog_credential_binding_bytes(&[control.clone(), data.clone()]).unwrap();
        assert_eq!(left, right);
        assert!(canonicalize_catalog_credential_bindings(vec![data.clone(), data]).is_err());
        assert!(
            canonicalize_catalog_credential_bindings(vec![
                control;
                MAX_CATALOG_CREDENTIAL_BINDINGS + 1
            ])
            .is_err()
        );
    }

    #[test]
    fn canonical_binding_discriminants_preserve_data_and_append_metadata() {
        let purpose_offset = CREDENTIAL_BINDING_DOMAIN.len() + std::mem::size_of::<u32>();
        let data = canonical_catalog_credential_binding_bytes(&[static_data_binding("blue")])
            .expect("data binding bytes");
        let metadata = canonical_catalog_credential_binding_bytes(&[metadata_binding()])
            .expect("metadata binding bytes");

        assert_eq!(data[purpose_offset], 1);
        assert_eq!(metadata[purpose_offset], 2);
    }

    #[test]
    fn access_domain_is_order_independent_but_definition_and_generation_sensitive() {
        let uri = CatalogNonSecretProperty::try_new("uri", "https://catalog.example/v1").unwrap();
        let warehouse = CatalogNonSecretProperty::try_new("warehouse", "s3://warehouse").unwrap();
        let first =
            access_input("blue", vec![warehouse.clone(), uri.clone()]).derive_access_domain();
        let reordered = access_input("blue", vec![uri, warehouse]).derive_access_domain();
        let rotated = access_input(
            "green",
            vec![
                CatalogNonSecretProperty::try_new("uri", "https://catalog.example/v1").unwrap(),
                CatalogNonSecretProperty::try_new("warehouse", "s3://warehouse").unwrap(),
            ],
        )
        .derive_access_domain();
        let reformatted = CatalogStorageAccessDomainInput::try_new(
            ConnectorName::parse("iceberg").unwrap(),
            CatalogName::try_from_canonical("analytics").unwrap(),
            3,
            vec![
                CatalogNonSecretProperty::try_new("uri", "https://catalog.example/v1").unwrap(),
                CatalogNonSecretProperty::try_new("warehouse", "s3://warehouse").unwrap(),
            ],
            static_data_binding("blue"),
            None,
        )
        .unwrap()
        .derive_access_domain();
        assert_eq!(first, reordered);
        assert_ne!(first, rotated);
        assert_ne!(first, reformatted);
        assert_eq!(
            first.as_bytes(),
            &[
                2, 67, 53, 41, 126, 17, 195, 228, 118, 40, 75, 52, 156, 194, 211, 125, 242, 71,
                160, 209, 154, 69, 176, 118, 34, 81, 160, 130, 132, 245, 154, 85,
            ]
        );
    }

    #[test]
    fn access_domain_retains_the_exact_storage_purpose_and_consumer_role() {
        let data = access_input("blue", vec![]).derive_access_domain();
        let metadata = CatalogStorageAccessDomainInput::try_new(
            ConnectorName::parse("iceberg").unwrap(),
            CatalogName::try_from_canonical("analytics").unwrap(),
            2,
            vec![],
            CatalogCredentialBinding::try_new(
                CatalogCredentialPurpose::ObjectStoreMetadata,
                CredentialConsumerRole::Coordinator,
                CatalogCredentialMode::Static(static_reference("blue")),
            )
            .unwrap(),
            None,
        )
        .unwrap()
        .derive_access_domain();

        assert_ne!(data, metadata);
    }

    #[test]
    fn secret_like_property_keys_and_unnormalized_prefixes_are_rejected() {
        assert!(CatalogNonSecretProperty::try_new("access_key_id", "not-allowed").is_err());
        assert!(CatalogNonSecretProperty::try_new("aws.s3.access.key", "not-allowed").is_err());
        assert!(CatalogNonSecretProperty::try_new("aws.s3.accesskeyid", "not-allowed").is_err());
        assert!(CatalogNonSecretProperty::try_new("aws.s3.secret.key", "not-allowed").is_err());
        assert!(CatalogNonSecretProperty::try_new("session_token", "not-allowed").is_err());
        assert!(
            CatalogNonSecretProperty::try_new(
                "uri",
                "https://user:secret@catalog.example/v1?token=leak"
            )
            .is_err()
        );
        assert!(StorageCredentialScopePrefix::try_from_normalized("S3://bucket/").is_err());
        assert!(StorageCredentialScopePrefix::try_from_normalized("s3://bucket/?token=x").is_err());
        assert!(
            StorageCredentialScopePrefix::try_from_normalized("s3://user:secret@bucket/a/")
                .is_err()
        );
        assert!(StorageCredentialScopePrefix::try_from_normalized("gs://bucket/a/").is_err());
        assert!(StorageCredentialScopePrefix::try_from_normalized("s3://bucket/a/../b/").is_err());
    }

    #[test]
    fn local_and_hdfs_catalogs_mint_explicit_binding_free_domains() {
        let connector = ConnectorName::parse("iceberg").unwrap();
        let catalog = CatalogName::try_from_canonical("analytics").unwrap();
        let properties =
            vec![CatalogNonSecretProperty::try_new("warehouse", "file:///warehouse").unwrap()];
        let local = CatalogStorageAccessDomainInput::try_new_uncredentialed(
            connector.clone(),
            catalog.clone(),
            2,
            properties,
            CatalogUncredentialedStorageKind::Local,
            None,
        )
        .unwrap()
        .derive_access_domain();
        let hdfs = CatalogStorageAccessDomainInput::try_new_uncredentialed(
            connector,
            catalog,
            2,
            vec![
                CatalogNonSecretProperty::try_new("warehouse", "hdfs://namenode:8020/warehouse")
                    .unwrap(),
            ],
            CatalogUncredentialedStorageKind::Hdfs,
            Some("NameNode:8020"),
        )
        .unwrap()
        .derive_access_domain();
        assert_ne!(local, hdfs);
        assert!(
            CatalogStorageAccessDomainInput::try_new_uncredentialed(
                ConnectorName::parse("iceberg").unwrap(),
                CatalogName::try_from_canonical("analytics").unwrap(),
                2,
                vec![],
                CatalogUncredentialedStorageKind::Hdfs,
                None,
            )
            .is_err()
        );
    }
}
