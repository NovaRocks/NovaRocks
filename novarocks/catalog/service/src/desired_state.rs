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

//! The single typed contract for catalog desired state.
//!
//! A deployment selects exactly one [`CatalogDesiredStateSourceMode`] before
//! startup produces any side effect, and every mode answers the same question
//! in the same type: what is the *complete* set of catalogs this deployment
//! wants, right now.  That answer is a [`CatalogDesiredStateSnapshot`], and it
//! is the only input the projection materializes from.
//!
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use novarocks_cluster_types::CoordinatorProcessId;
use novarocks_connector_types::{
    CatalogCredentialBinding, CatalogHandle, CatalogNonSecretProperty, CatalogProperties,
    CatalogProperty, CatalogVersion, ConnectorInstanceId, ConnectorProviderId,
    MAX_CATALOG_NON_SECRET_PROPERTIES, canonical_catalog_credential_binding_bytes,
    canonicalize_catalog_credential_bindings,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{CatalogApplicationError, CatalogApplicationErrorKind};

mod dev_memory;
pub use dev_memory::{DevMemoryCatalogEntry, DevMemoryCatalogSource, PreparedDevMemoryCatalog};

/// Domain separator for the snapshot identity digest.
const SNAPSHOT_IDENTITY_DOMAIN: &[u8] = b"novarocks/coordinator/catalog/desired-state/snapshot/v3";

/// Domain separator for a catalog execution definition version.
///
/// This deliberately differs from [`SNAPSHOT_IDENTITY_DOMAIN`]: a snapshot
/// identity describes the complete desired set for diagnostics, while a
/// catalog version identifies one credential-free execution definition that a
/// backend may materialize and retain after a Coordinator restart.
const CATALOG_VERSION_DOMAIN: &[u8] = b"novarocks/coordinator/catalog/execution-definition/v2";

const STATIC_DEPLOYMENT_PUBLIC_FORMAT_VERSION: u8 = 1;

/// The closed set of catalog desired-state source modes.
///
/// The modes are mutually exclusive by construction: a deployment names one,
/// and [`CatalogDesiredStateSource`] binds that one to an authority.  There is
/// no merge of two modes into a dual authority and no runtime switch.
// Design: ADR-0292 (docs/adr/ADR-0292-install-catalogs-and-credentials-per-native-role.md)
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CatalogDesiredStateSourceMode {
    /// Development SQL writes a process-local source bound to this FE identity.
    DevMemory,
    /// Pre-deployment configuration files are the authority.
    StaticFile,
}

impl CatalogDesiredStateSourceMode {
    /// Stable identifier for logs and operator-facing errors.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DevMemory => "dev-memory",
            Self::StaticFile => "static-file",
        }
    }

    pub fn require_implemented(self) -> Result<(), CatalogApplicationError> {
        match self {
            Self::DevMemory if !cfg!(novarocks_dev_controls) => Err(unsupported_mode(
                self,
                "serve development catalog desired state",
            )),
            Self::DevMemory | Self::StaticFile => Ok(()),
        }
    }
}

/// One catalog's logical configuration, exactly as its source declares it.
///
/// The field set is closed and deliberately narrow.  A resolved secret, the
/// attachment identity, a CAS version, a runtime generation, a Ready or
/// Unavailable state, and a background cursor are all absent — not omitted for
/// brevity, but excluded because each names a fact about *one* deployment's
/// current process or store rather than what the operator asked for.  That
/// exclusion is what makes this type the unit a `SemanticRebind` clone carries
/// across a deployment boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogLogicalConfig {
    instance_id: ConnectorInstanceId,
    provider_id: ConnectorProviderId,
    display_name: String,
    durable_properties: Vec<(String, String)>,
    credential_bindings: Vec<CatalogCredentialBinding>,
    config_format_version: u8,
    deployment_version: Option<CatalogVersion>,
}

impl CatalogLogicalConfig {
    pub fn try_new(
        instance_id: ConnectorInstanceId,
        provider_id: ConnectorProviderId,
        display_name: impl Into<String>,
        durable_properties: Vec<(String, String)>,
        credential_bindings: Vec<CatalogCredentialBinding>,
        config_format_version: u8,
    ) -> Result<Self, CatalogApplicationError> {
        if config_format_version == 0 {
            return Err(invalid_logical_config(
                "config format version must be non-zero",
            ));
        }
        if durable_properties.len() > MAX_CATALOG_NON_SECRET_PROPERTIES {
            return Err(invalid_logical_config(format!(
                "catalog declares more than {MAX_CATALOG_NON_SECRET_PROPERTIES} non-secret properties"
            )));
        }
        let mut durable_properties = durable_properties
            .into_iter()
            .map(|(key, value)| {
                let property = CatalogNonSecretProperty::try_new(&key, &value)
                    .map_err(|error| invalid_logical_config(error.to_string()))?;
                Ok((property.key().to_string(), property.value().to_string()))
            })
            .collect::<Result<Vec<_>, CatalogApplicationError>>()?;
        durable_properties.sort_by(|left, right| left.0.cmp(&right.0));
        if durable_properties
            .windows(2)
            .any(|pair| pair[0].0 == pair[1].0)
        {
            return Err(invalid_logical_config(
                "duplicate catalog non-secret property key",
            ));
        }
        let credential_bindings = canonicalize_catalog_credential_bindings(credential_bindings)
            .map_err(|error| {
                invalid_logical_config(format!("invalid catalog credential bindings: {error}"))
            })?;
        Ok(Self {
            instance_id,
            provider_id,
            display_name: display_name.into(),
            durable_properties,
            credential_bindings,
            config_format_version,
            deployment_version: None,
        })
    }

    /// The catalog's SQL name.
    pub const fn instance_id(&self) -> &ConnectorInstanceId {
        &self.instance_id
    }

    /// The connector provider that serves this catalog, i.e. its `type`.
    pub const fn provider_id(&self) -> &ConnectorProviderId {
        &self.provider_id
    }

    pub fn display_name(&self) -> &str {
        &self.display_name
    }

    /// The connector properties the source declares, sorted by key.
    pub fn durable_properties(&self) -> &[(String, String)] {
        &self.durable_properties
    }

    pub fn credential_bindings(&self) -> &[CatalogCredentialBinding] {
        &self.credential_bindings
    }

    pub const fn config_format_version(&self) -> u8 {
        self.config_format_version
    }

    /// Length-framed contribution to the snapshot identity digest.
    ///
    /// Framing every variable-length field keeps two different configurations
    /// from hashing to one identity through boundary ambiguity.
    fn update_digest(&self, hasher: &mut Sha256) -> Result<(), CatalogApplicationError> {
        update_framed(hasher, self.instance_id.as_str().as_bytes());
        update_framed(hasher, self.provider_id.as_str().as_bytes());
        update_framed(hasher, self.display_name.as_bytes());
        hasher.update((self.durable_properties.len() as u64).to_be_bytes());
        for (key, value) in &self.durable_properties {
            update_framed(hasher, key.as_bytes());
            update_framed(hasher, value.as_bytes());
        }
        let binding_bytes = canonical_catalog_credential_binding_bytes(&self.credential_bindings)
            .map_err(|error| {
            invalid_logical_config(format!("invalid catalog credential bindings: {error}"))
        })?;
        update_framed(hasher, &binding_bytes);
        hasher.update([self.config_format_version]);
        if let Some(version) = &self.deployment_version {
            hasher.update(b"role-local-deployment-version");
            hasher.update(version.as_bytes());
        }
        Ok(())
    }
}

/// The identity the selected source gives one located desired-state entry.
///
/// Carried beside the logical config instead of inside it: under the dynamic
/// StateStore mode this is the durable attachment id, which names a record in
/// *this* deployment's store.  A `SemanticRebind` clone re-establishes it
/// rather than copying it, which is exactly why
/// [`CatalogLogicalConfig`] must not contain it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CatalogSourceEntryIdentity(Uuid);

impl CatalogSourceEntryIdentity {
    pub const fn new(identity: Uuid) -> Self {
        Self(identity)
    }

    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

/// One catalog the source located: its logical config plus the identity that
/// source gave it.
///
/// This is the unit of per-catalog materialization, and the reason the two
/// bootstrap failure scopes can be told apart at all: an entry exists only
/// because the enumeration completed, so a failure to materialize *this* entry
/// is a failure of one catalog and never of the snapshot.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogDesiredStateEntry {
    identity: CatalogSourceEntryIdentity,
    config: CatalogLogicalConfig,
    development_version: Option<CatalogVersion>,
}

impl CatalogDesiredStateEntry {
    pub const fn new(identity: CatalogSourceEntryIdentity, config: CatalogLogicalConfig) -> Self {
        Self {
            identity,
            config,
            development_version: None,
        }
    }

    /// Project an already prepared role-local definition into public desired state.
    /// The Provider resolves its deployment inputs independently by this exact handle.
    pub fn from_static_deployment(
        handle: CatalogHandle,
        provider: ConnectorProviderId,
    ) -> Result<Self, CatalogApplicationError> {
        let name = handle.catalog_name();
        let mut config = CatalogLogicalConfig::try_new(
            name.clone(),
            provider,
            name.as_str(),
            Vec::new(),
            Vec::new(),
            STATIC_DEPLOYMENT_PUBLIC_FORMAT_VERSION,
        )?;
        config.deployment_version = Some(handle.version());
        Ok(Self::new(
            CatalogSourceEntryIdentity::new(Uuid::now_v7()),
            config,
        ))
    }

    fn prepared_version(&self) -> Option<(CatalogDesiredStateSourceMode, CatalogVersion)> {
        self.development_version
            .map(|version| (CatalogDesiredStateSourceMode::DevMemory, version))
            .or_else(|| {
                self.config
                    .deployment_version
                    .map(|version| (CatalogDesiredStateSourceMode::StaticFile, version))
            })
    }

    pub const fn identity(&self) -> CatalogSourceEntryIdentity {
        self.identity
    }

    pub const fn config(&self) -> &CatalogLogicalConfig {
        &self.config
    }

    /// Projects one located desired-state entry into the immutable execution
    /// definition a Backend may materialize.
    ///
    pub fn catalog_properties(
        &self,
        mode: CatalogDesiredStateSourceMode,
    ) -> Result<CatalogProperties, CatalogApplicationError> {
        let config = self.config();
        let provider_id = config.provider_id().clone();
        let mut execution_properties = config
            .durable_properties()
            .iter()
            .map(|(key, value)| CatalogProperty::new(key, value))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| projection_error(config, error))?;
        execution_properties.sort_by(|left, right| left.key().cmp(right.key()));

        let binding_bytes =
            canonical_catalog_credential_binding_bytes(config.credential_bindings())
                .map_err(|error| projection_error(config, error))?;

        let version = match self.prepared_version() {
            Some((prepared_mode, version)) if prepared_mode == mode => version,
            Some(_) => {
                return Err(invalid_logical_config(
                    "prepared catalog version belongs to a different source",
                ));
            }
            None if mode == CatalogDesiredStateSourceMode::DevMemory => {
                return Err(invalid_logical_config(
                    "development catalog requires a prepared process-local version",
                ));
            }
            None => CatalogVersion::from_bytes(self.execution_definition_digest(
                mode,
                &provider_id,
                &execution_properties,
                &binding_bytes,
            )),
        };
        let handle = CatalogHandle::new(config.instance_id().clone(), version);
        CatalogProperties::new(
            handle,
            provider_id,
            u32::from(config.config_format_version()),
            execution_properties,
            config.credential_bindings().to_vec(),
        )
        .map_err(|error| projection_error(config, error))
    }

    fn execution_definition_digest(
        &self,
        mode: CatalogDesiredStateSourceMode,
        provider_id: &ConnectorProviderId,
        execution_properties: &[CatalogProperty],
        binding_bytes: &[u8],
    ) -> [u8; 32] {
        let config = self.config();
        let mut hasher = Sha256::new();
        hasher.update(CATALOG_VERSION_DOMAIN);
        update_framed(&mut hasher, mode.as_str().as_bytes());
        update_framed(&mut hasher, config.instance_id().as_str().as_bytes());
        update_framed(&mut hasher, provider_id.as_str().as_bytes());
        hasher.update(u32::from(config.config_format_version()).to_be_bytes());
        hasher.update((execution_properties.len() as u64).to_be_bytes());
        for property in execution_properties {
            update_framed(&mut hasher, property.key().as_bytes());
            update_framed(&mut hasher, property.value().as_bytes());
        }
        update_framed(&mut hasher, binding_bytes);
        hasher.update(b"static-file-config");
        hasher.finalize().into()
    }
}

/// A content identity for one snapshot, for diagnostics and logical export.
///
/// The digest covers the logical configs and nothing else, so it is stable
/// across a `SemanticRebind` clone and across a source re-minting entry
/// identities: two deployments that want the same catalogs report the same
/// snapshot identity.  It deliberately does not identify the *store* the
/// snapshot came from — the mode does that.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CatalogDesiredStateSnapshotIdentity {
    mode: CatalogDesiredStateSourceMode,
    catalog_count: usize,
    digest: [u8; 32],
}

impl CatalogDesiredStateSnapshotIdentity {
    pub const fn mode(&self) -> CatalogDesiredStateSourceMode {
        self.mode
    }

    pub const fn catalog_count(&self) -> usize {
        self.catalog_count
    }

    pub const fn digest(&self) -> [u8; 32] {
        self.digest
    }

    /// Short, stable rendering for logs.
    pub fn short_digest(&self) -> String {
        hex::encode(&self.digest[..8])
    }
}

/// The exact, complete set of catalog logical configs one enumeration produced.
///
/// "Complete" is the load-bearing word.  A reconcile treats every catalog
/// missing from a snapshot as no longer wanted, so a snapshot that lost entries
/// would silently retire live catalogs.  That is why the only constructor
/// validates, why a source that cannot finish enumerating reports
/// [`CatalogApplicationErrorKind::DesiredStateEnumerationIncomplete`] rather
/// than an empty snapshot, and why the identity is computed here instead of
/// being supplied — a caller cannot hand over an identity that disagrees with
/// the content it describes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CatalogDesiredStateSnapshot {
    identity: CatalogDesiredStateSnapshotIdentity,
    entries: BTreeMap<ConnectorInstanceId, CatalogDesiredStateEntry>,
}

impl CatalogDesiredStateSnapshot {
    /// Validates one complete enumeration into a snapshot.
    ///
    /// Rejecting a duplicate catalog name here rather than letting the last
    /// entry win is what keeps "complete" honest: a source that declared one
    /// name twice has not told us which configuration it wants, and picking one
    /// would materialize a catalog nobody asked for.
    pub fn try_new(
        mode: CatalogDesiredStateSourceMode,
        entries: impl IntoIterator<Item = CatalogDesiredStateEntry>,
    ) -> Result<Self, CatalogApplicationError> {
        let mut located = BTreeMap::new();
        for entry in entries {
            let prepared = entry.prepared_version();
            if prepared.is_some_and(|(prepared_mode, _)| prepared_mode != mode)
                || (mode == CatalogDesiredStateSourceMode::DevMemory && prepared.is_none())
            {
                return Err(untrustworthy_enumeration(
                    mode,
                    "a prepared catalog version must belong to the selected source",
                ));
            }
            if entry
                .config()
                .instance_id()
                .as_str()
                .eq_ignore_ascii_case(novarocks_catalog_types::naming::SYSTEM_CATALOG)
            {
                return Err(untrustworthy_enumeration(
                    mode,
                    "the built-in system catalog cannot be an external desired-state entry",
                ));
            }
            if entry.config().config_format_version() == 0 {
                return Err(untrustworthy_enumeration(
                    mode,
                    format!(
                        "catalog `{}` declares no config format version",
                        entry.config().instance_id().as_str()
                    ),
                ));
            }
            match located.entry(entry.config().instance_id().clone()) {
                Entry::Vacant(vacant) => {
                    vacant.insert(entry);
                }
                Entry::Occupied(occupied) => {
                    return Err(untrustworthy_enumeration(
                        mode,
                        format!(
                            "catalog `{}` is declared more than once",
                            occupied.key().as_str()
                        ),
                    ));
                }
            }
        }
        let mut hasher = Sha256::new();
        hasher.update(SNAPSHOT_IDENTITY_DOMAIN);
        hasher.update((located.len() as u64).to_be_bytes());
        for entry in located.values() {
            entry.config().update_digest(&mut hasher)?;
            if let Some(version) = &entry.development_version {
                hasher.update(b"development-catalog-version");
                hasher.update(version.as_bytes());
            }
        }
        Ok(Self {
            identity: CatalogDesiredStateSnapshotIdentity {
                mode,
                catalog_count: located.len(),
                digest: hasher.finalize().into(),
            },
            entries: located,
        })
    }

    pub const fn identity(&self) -> &CatalogDesiredStateSnapshotIdentity {
        &self.identity
    }

    pub const fn mode(&self) -> CatalogDesiredStateSourceMode {
        self.identity.mode
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Whether the source wants this catalog.
    pub fn wants(&self, instance_id: &ConnectorInstanceId) -> bool {
        self.entries.contains_key(instance_id)
    }

    /// The logical export: what a `SemanticRebind` clone carries.
    pub fn logical_configs(&self) -> impl Iterator<Item = &CatalogLogicalConfig> {
        self.entries.values().map(CatalogDesiredStateEntry::config)
    }

    /// Projects the exact complete desired-state snapshot into stable,
    /// credential-free catalog materialization inputs in catalog-name order.
    ///
    /// Callers that need a query-wide subset choose from this complete set;
    /// they must not re-read a source or re-derive an individual version from
    /// a different snapshot.
    pub fn catalog_properties(&self) -> Result<Vec<CatalogProperties>, CatalogApplicationError> {
        self.entries
            .values()
            .map(|entry| entry.catalog_properties(self.mode()))
            .collect()
    }

    /// The located entries, in catalog-name order, for materialization.
    pub(crate) fn into_entries(self) -> impl Iterator<Item = CatalogDesiredStateEntry> {
        self.entries.into_values()
    }

    /// Returns the entry from this exact snapshot, without consulting a
    /// second authority. StaticFile deliberately has no reload/watch path.
    pub(crate) fn locate(
        &self,
        instance_id: &ConnectorInstanceId,
    ) -> Option<CatalogDesiredStateEntry> {
        self.entries.get(instance_id).cloned()
    }
}

/// The complete source input composition validates before it opens runtime
/// resources. StaticFile carries its already parsed, bounded snapshot; it is
/// not a path that a later owner can reopen or reinterpret.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogDesiredStateSourceInput {
    DevMemory,
    StaticFile(CatalogDesiredStateSnapshot),
}

impl CatalogDesiredStateSourceInput {
    pub const fn mode(&self) -> CatalogDesiredStateSourceMode {
        match self {
            Self::DevMemory => CatalogDesiredStateSourceMode::DevMemory,
            Self::StaticFile(_) => CatalogDesiredStateSourceMode::StaticFile,
        }
    }
}

/// The desired-state source this coordinator was composed with.
///
/// A source is bound once, from one mode, and never rebound: the type holds no
/// interior mutability and the port that owns it takes it by value at
/// construction.  "Which authority serves catalog desired state" is therefore a
/// composition-time fact, not a runtime one.
pub struct CatalogDesiredStateSource {
    mode: CatalogDesiredStateSourceMode,
    authority: CatalogDesiredStateAuthority,
}

enum CatalogDesiredStateAuthority {
    DevMemory(DevMemoryCatalogSource),
    StaticFile(CatalogDesiredStateSnapshot),
}

impl CatalogDesiredStateSource {
    /// Binds an already validated composition input to its sole authority.
    pub fn from_input(
        input: CatalogDesiredStateSourceInput,
        coordinator: CoordinatorProcessId,
    ) -> Result<Self, CatalogApplicationError> {
        input.mode().require_implemented()?;
        match input {
            CatalogDesiredStateSourceInput::DevMemory => Ok(Self::development_memory(coordinator)),
            CatalogDesiredStateSourceInput::StaticFile(snapshot) => Self::static_file(snapshot),
        }
    }

    fn development_memory(coordinator: CoordinatorProcessId) -> Self {
        Self {
            mode: CatalogDesiredStateSourceMode::DevMemory,
            authority: CatalogDesiredStateAuthority::DevMemory(DevMemoryCatalogSource::new(
                coordinator,
            )),
        }
    }

    /// The StaticFile source reads only the exact snapshot preflight created.
    pub fn static_file(
        snapshot: CatalogDesiredStateSnapshot,
    ) -> Result<Self, CatalogApplicationError> {
        if snapshot.mode() != CatalogDesiredStateSourceMode::StaticFile {
            return Err(CatalogApplicationError::new(
                CatalogApplicationErrorKind::InvalidRequest,
                "the static-file catalog source requires a static-file snapshot",
            ));
        }
        Ok(Self {
            mode: CatalogDesiredStateSourceMode::StaticFile,
            authority: CatalogDesiredStateAuthority::StaticFile(snapshot),
        })
    }

    pub const fn mode(&self) -> CatalogDesiredStateSourceMode {
        self.mode
    }

    pub(crate) fn development_authority(&self) -> Option<&DevMemoryCatalogSource> {
        match &self.authority {
            CatalogDesiredStateAuthority::DevMemory(source) => Some(source),
            _ => None,
        }
    }

    pub fn enumerate(&self) -> Result<CatalogDesiredStateSnapshot, CatalogApplicationError> {
        match &self.authority {
            CatalogDesiredStateAuthority::StaticFile(snapshot) => Ok(snapshot.clone()),
            CatalogDesiredStateAuthority::DevMemory(source) => {
                CatalogDesiredStateSnapshot::try_new(
                    self.mode,
                    source
                        .snapshot()?
                        .into_iter()
                        .map(|entry| entry.desired().clone()),
                )
            }
        }
    }

    pub(crate) fn locate(
        &self,
        instance_id: &ConnectorInstanceId,
    ) -> Result<Option<CatalogDesiredStateEntry>, CatalogApplicationError> {
        match &self.authority {
            CatalogDesiredStateAuthority::StaticFile(snapshot) => Ok(snapshot.locate(instance_id)),
            CatalogDesiredStateAuthority::DevMemory(source) => Ok(source
                .locate(instance_id)?
                .map(|entry| entry.desired().clone())),
        }
    }

    pub(crate) fn require_development_authority(
        &self,
    ) -> Result<&DevMemoryCatalogSource, CatalogApplicationError> {
        self.development_authority().ok_or_else(|| {
            CatalogApplicationError::new(
                CatalogApplicationErrorKind::UnsupportedSourceMode,
                "catalog desired state is owned by the `static-file` source of this deployment; SQL CREATE/DROP CATALOG is not admitted",
            )
        })
    }
}

fn unsupported_mode(
    mode: CatalogDesiredStateSourceMode,
    operation: &str,
) -> CatalogApplicationError {
    CatalogApplicationError::new(
        CatalogApplicationErrorKind::UnsupportedSourceMode,
        format!(
            "this build implements no catalog desired-state authority for the `{}` source mode \
             and cannot {operation}",
            mode.as_str()
        ),
    )
}

fn untrustworthy_enumeration(
    mode: CatalogDesiredStateSourceMode,
    detail: impl std::fmt::Display,
) -> CatalogApplicationError {
    CatalogApplicationError::new(
        CatalogApplicationErrorKind::DesiredStateEnumerationIncomplete,
        format!(
            "catalog desired state could not be enumerated completely from the `{}` source: \
             {detail}",
            mode.as_str()
        ),
    )
}

fn update_framed(hasher: &mut Sha256, value: &[u8]) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value);
}

fn projection_error(
    config: &CatalogLogicalConfig,
    error: novarocks_connector_types::ConnectorError,
) -> CatalogApplicationError {
    CatalogApplicationError::new(
        CatalogApplicationErrorKind::InvalidRequest,
        format!(
            "catalog `{}` cannot be projected into distributed execution properties: {error}",
            config.instance_id().as_str()
        ),
    )
}

fn invalid_logical_config(detail: impl std::fmt::Display) -> CatalogApplicationError {
    CatalogApplicationError::new(
        CatalogApplicationErrorKind::InvalidRequest,
        format!("invalid catalog logical configuration: {detail}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deployed_catalog_projects_only_its_exact_handle_and_provider() {
        let name = ConnectorInstanceId::parse("warehouse").unwrap();
        let provider = ConnectorProviderId::parse("iceberg").unwrap();
        let handle =
            |byte| CatalogHandle::new(name.clone(), CatalogVersion::from_bytes([byte; 32]));
        let deployed = |byte| {
            CatalogDesiredStateEntry::from_static_deployment(handle(byte), provider.clone())
                .unwrap()
        };
        let mode = CatalogDesiredStateSourceMode::StaticFile;
        let first = CatalogDesiredStateSnapshot::try_new(mode, [deployed(1)]).unwrap();
        let restarted = CatalogDesiredStateSnapshot::try_new(mode, [deployed(1)]).unwrap();
        let changed = CatalogDesiredStateSnapshot::try_new(mode, [deployed(2)]).unwrap();
        assert_eq!(first.identity(), restarted.identity());
        assert_ne!(first.identity(), changed.identity());
        let properties = first.catalog_properties().unwrap();
        assert_eq!(properties[0].handle(), &handle(1));
        assert_eq!(properties[0].provider_id(), &provider);
        assert!(properties[0].execution_properties().is_empty());
        assert!(properties[0].credential_bindings().is_empty());
        assert!(
            CatalogDesiredStateSnapshot::try_new(
                CatalogDesiredStateSourceMode::DevMemory,
                [deployed(1)],
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn development_desired_state_projects_its_own_versions_and_restarts_empty() {
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let source = CatalogDesiredStateSource::development_memory(coordinator);
        let desired = source.development_authority().unwrap();
        let name = ConnectorInstanceId::parse("warehouse").unwrap();
        let config = CatalogLogicalConfig::try_new(
            name.clone(),
            ConnectorProviderId::parse("iceberg").unwrap(),
            name.as_str(),
            vec![
                ("iceberg.catalog.type".into(), "rest".into()),
                ("uri".into(), "https://catalog.example".into()),
            ],
            Vec::new(),
            1,
        )
        .unwrap();
        let prepared = desired.prepare_create(config).unwrap();
        assert!(source.enumerate().unwrap().is_empty());
        let entry = desired.publish(prepared).unwrap();
        let enumerated = source.enumerate().unwrap().catalog_properties().unwrap();
        assert_eq!(enumerated.as_slice(), &[entry.properties().clone()]);
        let located = source.locate(&name).unwrap().unwrap();
        assert_eq!(located.identity(), entry.desired().identity());

        let restarted = CatalogDesiredStateSource::development_memory(
            novarocks_cluster_types::testkit::coordinator_process_id(),
        );
        assert!(restarted.enumerate().unwrap().is_empty());
    }

    fn config(name: &str, display: &str) -> CatalogLogicalConfig {
        CatalogLogicalConfig::try_new(
            ConnectorInstanceId::parse(name).expect("instance ID"),
            ConnectorProviderId::parse("iceberg").expect("provider ID"),
            display,
            vec![("type".to_string(), "iceberg".to_string())],
            Vec::new(),
            STATIC_DEPLOYMENT_PUBLIC_FORMAT_VERSION,
        )
        .expect("valid logical config")
    }

    fn entry(name: &str, display: &str) -> CatalogDesiredStateEntry {
        CatalogDesiredStateEntry::new(
            CatalogSourceEntryIdentity::new(Uuid::now_v7()),
            config(name, display),
        )
    }

    fn entry_with_identity(
        identity: Uuid,
        properties: Vec<(String, String)>,
    ) -> CatalogDesiredStateEntry {
        CatalogDesiredStateEntry::new(
            CatalogSourceEntryIdentity::new(identity),
            CatalogLogicalConfig::try_new(
                ConnectorInstanceId::parse("catalog.analytics").expect("instance ID"),
                ConnectorProviderId::parse("iceberg").expect("provider ID"),
                "analytics",
                properties,
                Vec::new(),
                STATIC_DEPLOYMENT_PUBLIC_FORMAT_VERSION,
            )
            .expect("valid logical config"),
        )
    }

    #[test]
    fn reserved_system_entry_refuses_the_complete_desired_state_snapshot_for_every_source() {
        for mode in [
            CatalogDesiredStateSourceMode::StaticFile,
            CatalogDesiredStateSourceMode::DevMemory,
        ] {
            for name in ["system", "SyStEm"] {
                let error = CatalogDesiredStateSnapshot::try_new(
                    mode,
                    [entry("catalog.valid", "valid"), entry(name, "reserved")],
                )
                .unwrap_err();
                assert_eq!(
                    error.kind(),
                    CatalogApplicationErrorKind::DesiredStateEnumerationIncomplete
                );
            }
        }
    }

    #[test]
    fn snapshot_identity_covers_logical_configuration_and_ignores_entry_identity() {
        let first = CatalogDesiredStateSnapshot::try_new(
            CatalogDesiredStateSourceMode::StaticFile,
            [
                entry("catalog.analytics", "analytics"),
                entry("catalog.raw", "raw"),
            ],
        )
        .expect("snapshot");
        // Same logical configuration, freshly minted entry identities and the
        // opposite enumeration order: a `SemanticRebind` clone must report the
        // same snapshot identity as its source.
        let second = CatalogDesiredStateSnapshot::try_new(
            CatalogDesiredStateSourceMode::StaticFile,
            [
                entry("catalog.raw", "raw"),
                entry("catalog.analytics", "analytics"),
            ],
        )
        .expect("snapshot");
        assert_eq!(first.identity(), second.identity());
        assert_eq!(first.identity().catalog_count(), 2);

        let renamed = CatalogDesiredStateSnapshot::try_new(
            CatalogDesiredStateSourceMode::StaticFile,
            [
                entry("catalog.analytics", "analytics"),
                entry("catalog.raw", "raw-2"),
            ],
        )
        .expect("snapshot");
        assert_ne!(
            first.identity(),
            renamed.identity(),
            "a changed logical configuration must change the snapshot identity"
        );
    }

    #[test]
    fn a_duplicate_catalog_name_is_an_untrustworthy_enumeration_not_a_last_writer_win() {
        let error = CatalogDesiredStateSnapshot::try_new(
            CatalogDesiredStateSourceMode::StaticFile,
            [
                entry("catalog.analytics", "first"),
                entry("catalog.analytics", "second"),
            ],
        )
        .expect_err("a duplicated catalog name must fail the whole snapshot");
        assert_eq!(
            error.kind(),
            CatalogApplicationErrorKind::DesiredStateEnumerationIncomplete
        );
    }

    #[test]
    fn static_catalog_version_ignores_reminted_identity_and_property_order() {
        let first = entry_with_identity(
            Uuid::from_bytes([4; 16]),
            vec![
                ("warehouse".to_string(), "s3://warehouse".to_string()),
                ("catalog_uri".to_string(), "http://catalog".to_string()),
            ],
        );
        let second = entry_with_identity(
            Uuid::from_bytes([5; 16]),
            vec![
                ("catalog_uri".to_string(), "http://catalog".to_string()),
                ("warehouse".to_string(), "s3://warehouse".to_string()),
            ],
        );
        let first_properties = first
            .catalog_properties(CatalogDesiredStateSourceMode::StaticFile)
            .expect("first static properties");
        let second_properties = second
            .catalog_properties(CatalogDesiredStateSourceMode::StaticFile)
            .expect("second static properties");
        assert_eq!(first_properties.handle(), second_properties.handle());
        assert_eq!(
            first_properties.execution_properties()[0].key(),
            "catalog_uri",
            "projection must carry canonical property order"
        );
    }

    #[tokio::test]
    async fn static_file_uses_its_exact_snapshot_and_rejects_sql_mutation() {
        let snapshot = CatalogDesiredStateSnapshot::try_new(
            CatalogDesiredStateSourceMode::StaticFile,
            [entry("catalog.analytics", "analytics")],
        )
        .expect("static snapshot");
        let source =
            CatalogDesiredStateSource::static_file(snapshot.clone()).expect("static source");
        assert_eq!(source.mode(), CatalogDesiredStateSourceMode::StaticFile);
        assert_eq!(
            source.enumerate().expect("static enumeration").identity(),
            snapshot.identity()
        );
        let error = match source.require_development_authority() {
            Ok(_) => panic!("StaticFile must reject SQL mutation"),
            Err(error) => error,
        };
        assert_eq!(
            error.kind(),
            CatalogApplicationErrorKind::UnsupportedSourceMode
        );
        assert_eq!(
            novarocks_failure_types::FailureProjection::failure_fact(&error).class(),
            novarocks_failure_types::FailureClass::Unsupported
        );
    }
}
