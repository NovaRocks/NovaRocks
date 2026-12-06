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

use super::report::{
    CatalogObservation, CatalogPropertyReport, ReferenceUse, Source, catalog_property_report,
};
use crate::deployment_config::{declared, public_declaration};

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io;
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};
use novarocks_catalog::{
    CatalogDesiredStateEntry, CatalogDesiredStateSnapshot, CatalogDesiredStateSourceMode,
};
use novarocks_config_value::parse_list;
use novarocks_connector_contract::{
    CatalogHandle, CatalogManagementMode, CatalogVersion, ConnectorInstanceId, ConnectorProviderId,
};
use novarocks_execution_contract::membership::CatalogManifest;
use novarocks_iceberg::catalog_config::{
    IcebergCatalogConfiguration, IcebergCatalogKind, IcebergS3Deployment,
    PreparedIcebergRestDeployment,
};
use novarocks_paimon::role_binding::{PausedPaimonDeployment, prepare_paused_paimon_deployment};
use novarocks_type_contract::CanonicalFactWriter;
use novarocks_types::ClusterRole;
use sha2::{Digest, Sha256};

use super::catalog_declaration::{
    PreparedIcebergDeclaration, prepare_iceberg_catalog_file, read_catalog_properties,
};
#[cfg(test)]
use super::catalog_files::{CatalogDeploymentConfig, CatalogDeploymentFiles};
use super::catalog_files::{CatalogFiles, discover_static};
use super::declarations::DeclarationRegistry;
use super::properties::RawProperty;
use super::references::{EnvNamespaces, ReferenceSegment, References};
use super::report::{DefaultSource, DiagnosticKind, FilePurpose, RuntimeState};
use super::role_directory::{RoleDirectory, RolePath};

/// The complete catalog configuration admitted before starting a role.
#[derive(Clone)]
pub enum PreparedCatalogDeployment {
    Static(BTreeMap<ConnectorInstanceId, PreparedRoleCatalog>),
    DevMemory,
}

impl PreparedCatalogDeployment {
    pub fn mode(&self) -> CatalogManagementMode {
        match self {
            Self::Static(_) => CatalogManagementMode::Static,
            Self::DevMemory => CatalogManagementMode::DevMemory,
        }
    }

    /// The FE's public static enumeration uses the same names and versions
    /// as its private Provider lookups. No resolved setting enters it.
    pub fn static_desired_state_snapshot(&self) -> Result<Option<CatalogDesiredStateSnapshot>> {
        let Self::Static(catalogs) = self else {
            return Ok(None);
        };
        let entries = catalogs
            .values()
            .map(|catalog| {
                CatalogDesiredStateEntry::from_static_deployment(
                    catalog.handle().clone(),
                    catalog.provider_id(),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(CatalogDesiredStateSnapshot::try_new(
            CatalogDesiredStateSourceMode::StaticFile,
            entries,
        )?))
    }

    /// The BE advertises the same exact handles it prepared locally.
    pub fn manifest(&self) -> Result<CatalogManifest> {
        match self {
            Self::Static(catalogs) => CatalogManifest::try_from_handles(
                catalogs.values().map(|entry| entry.handle().clone()),
            ),
            Self::DevMemory => CatalogManifest::try_from_handles([]),
        }
        .context("prepare role-local catalog manifest")
    }
}

#[derive(Clone)]
pub enum PreparedRoleCatalog {
    Iceberg(Box<PreparedRoleIcebergCatalog>),
    PausedPaimon {
        handle: CatalogHandle,
        configuration: PausedPaimonDeployment,
    },
}

impl PreparedRoleCatalog {
    pub fn handle(&self) -> &CatalogHandle {
        match self {
            Self::Iceberg(entry) => &entry.handle,
            Self::PausedPaimon { handle, .. } => handle,
        }
    }

    fn provider_id(&self) -> ConnectorProviderId {
        let name = match self {
            Self::Iceberg(_) => "iceberg",
            Self::PausedPaimon { .. } => "paimon",
        };
        ConnectorProviderId::parse(name).expect("sealed catalog provider ID")
    }
}

#[derive(Clone)]
pub struct PreparedRoleIcebergCatalog {
    pub handle: CatalogHandle,
    pub catalog: RoleIcebergCatalog,
    pub storage: Option<IcebergS3Deployment>,
    pub parquet_use_column_index: bool,
}

#[derive(Clone)]
pub enum RoleIcebergCatalog {
    Rest(Box<PreparedIcebergRestDeployment>),
    Hive(Option<IcebergCatalogConfiguration>),
    Hadoop(IcebergCatalogConfiguration),
}

/// Read the selected role's catalog deployment without starting a Provider.
pub(crate) fn prepare_role_catalogs(
    directory: &mut RoleDirectory,
) -> Result<PreparedCatalogDeployment> {
    let registry = directory.registry();
    super::plugins::inspect_role(directory, registry)?;
    const CONFIG_DIR: &str = "catalog.config-dir";
    const DISABLED: &str = "catalog.disabled-catalogs";
    const SKIP: &str = "novarocks.catalog.skip-catalogs";

    let dynamic = directory.catalog_mode() == CatalogManagementMode::DevMemory;
    let skipped = if let Some(value) =
        directory.take_sidecar_literal(declared(FilePurpose::Sidecar, SKIP))?
    {
        let names = serde_json::from_str::<Vec<String>>(value.as_str()).map_err(|_| {
            directory.error(
                &value.source,
                DiagnosticKind::InvalidValue,
                Some("Expected a JSON string array"),
            )
        })?;
        directory.record_value(
            SKIP,
            &value,
            if dynamic {
                RuntimeState::AcceptedNoEffect
            } else {
                RuntimeState::Effective(value.as_str().to_owned())
            },
            "Literal catalog names skipped by NovaRocks",
        );
        names
    } else {
        directory.record_default(
            FilePurpose::Sidecar,
            SKIP,
            if dynamic {
                RuntimeState::AcceptedNoEffect
            } else {
                RuntimeState::Effective("[]".into())
            },
            DefaultSource::FixedByOwner,
            "Literal catalog names skipped by NovaRocks",
        );
        Vec::new()
    };
    if dynamic {
        return Ok(PreparedCatalogDeployment::DevMemory);
    }

    let path = directory
        .take_public(public_declaration(CONFIG_DIR))?
        .map(|value| {
            if value.as_str().is_empty() {
                return Err(directory.error(
                    &value.source,
                    DiagnosticKind::MissingValue,
                    Some("Expected a nonempty static catalog directory"),
                ));
            }
            let path = directory.resolve_loader_path(&value);
            directory.record_value(
                CONFIG_DIR,
                &value,
                path.report_value(),
                "Public catalog directory",
            );
            Ok((path, value.is_sensitive()))
        })
        .transpose()?;
    let default_path = directory.etc_dir().join("catalog");
    if path.is_none() {
        directory.record_default(
            FilePurpose::Server,
            CONFIG_DIR,
            RuntimeState::Effective(default_path.to_string_lossy().into_owned()),
            DefaultSource::Trino,
            "Default role catalog directory",
        );
    }
    let disabled = if let Some(value) = directory.take_public(public_declaration(DISABLED))? {
        let names = parse_list(value.as_str())
            .into_iter()
            .map(str::to_owned)
            .collect();
        directory.record_value(
            DISABLED,
            &value,
            RuntimeState::Effective(value.as_str().to_owned()),
            "Catalog names disabled in both engines",
        );
        names
    } else {
        directory.record_default(
            FilePurpose::Server,
            DISABLED,
            RuntimeState::Effective("[]".into()),
            DefaultSource::Trino,
            "Catalog names disabled in both engines",
        );
        Vec::new()
    };
    let public_path = path
        .as_ref()
        .map_or(default_path.as_path(), |(path, _)| path.path());
    let files = discover_static(
        directory.etc_dir(),
        public_path,
        path.is_some(),
        &disabled,
        &skipped,
    )
    .map_err(|error| visible_catalog_error(directory, path.as_ref(), error))?;
    let role = directory.role();
    let prepared = {
        let (namespaces, mut lookup) = directory.reference_context();
        prepare_static_catalogs(registry, role, &files, namespaces, &mut lookup)
    };
    let (prepared, reports) =
        prepared.map_err(|error| visible_catalog_error(directory, path.as_ref(), error))?;
    directory.report_mut().catalog_properties = reports;
    Ok(prepared)
}

fn visible_catalog_error(
    directory: &RoleDirectory,
    explicit_path: Option<&(RolePath, bool)>,
    error: anyhow::Error,
) -> anyhow::Error {
    let Some((path, sensitive)) = explicit_path else {
        return error;
    };
    let kind = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<io::Error>())
        .map_or(DiagnosticKind::ProviderConfiguration, |error| {
            DiagnosticKind::UnreadableFile(error.kind())
        });
    let source = path.error(directory, kind);
    if *sensitive {
        // The original chain can name the expanded directory and its members.
        source.into()
    } else {
        error.context(source)
    }
}

#[cfg(test)]
impl CatalogDeploymentConfig {
    /// Read, validate and freeze the entire role batch. The result contains
    /// neither live providers nor partially published catalog generations.
    pub fn prepare_with_env(
        &self,
        role: ClusterRole,
        role_toml: &Path,
        namespaces: Option<&[u8]>,
        mut lookup: impl FnMut(&str) -> Option<OsString>,
    ) -> Result<PreparedCatalogDeployment> {
        let files = match self.preflight(role, role_toml)? {
            CatalogDeploymentFiles::DevMemory => return Ok(PreparedCatalogDeployment::DevMemory),
            CatalogDeploymentFiles::Static(files) => files,
        };
        let registry = DeclarationRegistry::trino_484()?;
        let namespaces = EnvNamespaces::parse(namespaces).map_err(|error| {
            anyhow!(
                "invalid environment namespace declaration at line {} ({:?})",
                error.line,
                error.kind
            )
        })?;
        let mut environment = BTreeMap::new();
        let mut lookup_once = |key: &str| {
            environment
                .entry(key.to_owned())
                .or_insert_with(|| lookup(key))
                .clone()
        };
        prepare_static_catalogs(registry, role, &files, &namespaces, &mut lookup_once)
            .map(|(prepared, _)| prepared)
    }
}

enum FrozenCatalog {
    Iceberg(PreparedIcebergDeclaration),
    PausedPaimon(PreparedRoleCatalog, Vec<CatalogPropertyReport>),
}

fn prepare_static_catalogs(
    registry: &DeclarationRegistry,
    role: ClusterRole,
    files: &BTreeMap<ConnectorInstanceId, CatalogFiles>,
    namespaces: &EnvNamespaces,
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
) -> Result<(PreparedCatalogDeployment, Vec<CatalogPropertyReport>)> {
    // Freeze and verify all declaration facts before looking up any role credentials.
    let origin = |name: &ConnectorInstanceId, files: &CatalogFiles| {
        format!(
            "{role:?} catalog {} in {}",
            name.as_str(),
            files.properties().display()
        )
    };
    let declarations = files
        .iter()
        .map(|(name, files)| {
            let catalog = freeze_catalog(registry, name.clone(), files)
                .with_context(|| origin(name, files))?;
            Ok((name, files, catalog))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut prepared = BTreeMap::new();
    let mut reports = Vec::new();
    for (name, files, catalog) in declarations {
        let (entry, rows) = match catalog {
            FrozenCatalog::Iceberg(definition) => prepare_role_iceberg(
                &definition,
                registry,
                role,
                namespaces,
                lookup,
                files.properties(),
            )
            .with_context(|| origin(name, files))?,
            FrozenCatalog::PausedPaimon(entry, rows) => (entry, rows),
        };
        reports.extend(rows);
        prepared.insert(name.clone(), entry);
    }
    Ok((PreparedCatalogDeployment::Static(prepared), reports))
}

pub(super) fn public_catalog_supported(registry: &DeclarationRegistry, connector: &str) -> bool {
    // The public file shares Trino spelling and is prepared by a shared provider.
    // Provider-only catalogs have a distinct directory.
    connector == novarocks_iceberg::catalog_config::declarations::DECLARATIONS.connector
        && registry.catalog_owner(connector).is_some()
}

fn freeze_catalog(
    registry: &DeclarationRegistry,
    name: ConnectorInstanceId,
    files: &CatalogFiles,
) -> Result<FrozenCatalog> {
    let properties = read_catalog_properties(files.properties())?;
    let connector = properties
        .get("connector.name")
        .and_then(|value| std::str::from_utf8(&value.value).ok())
        .ok_or_else(|| anyhow!("requires literal connector.name"))?;
    match connector {
        connector if public_catalog_supported(registry, connector) => {
            prepare_iceberg_catalog_file(registry, name, files, properties)
                .map(FrozenCatalog::Iceberg)
        }
        "paimon" if matches!(files, CatalogFiles::NovaRocks { .. }) => {
            prepare_paused_paimon(registry, name, properties, files.properties())
                .map(|(entry, rows)| FrozenCatalog::PausedPaimon(entry, rows))
        }
        "paimon" => bail!("Paimon requires a NovaRocks catalog file"),
        _ => bail!("connector.name is not a supported catalog provider"),
    }
}

fn prepare_role_iceberg(
    definition: &PreparedIcebergDeclaration,
    registry: &DeclarationRegistry,
    role: ClusterRole,
    namespaces: &EnvNamespaces,
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
    file: &Path,
) -> Result<(PreparedRoleCatalog, Vec<CatalogPropertyReport>)> {
    let inputs = definition.resolve_with_namespaces(registry, role, namespaces, lookup)?;
    let (catalog, storage) = match inputs.kind() {
        IcebergCatalogKind::Rest => {
            let catalog = inputs
                .prepare_rest()?
                .expect("REST profile produces REST settings");
            (
                RoleIcebergCatalog::Rest(Box::new(catalog)),
                inputs.prepare_storage()?,
            )
        }
        IcebergCatalogKind::Hive => (
            RoleIcebergCatalog::Hive(inputs.prepare_hms_control()?),
            inputs.prepare_storage()?,
        ),
        IcebergCatalogKind::Hadoop => {
            let (catalog, storage) = inputs
                .prepare_hadoop()?
                .expect("Hadoop profile produces Hadoop settings");
            (RoleIcebergCatalog::Hadoop(catalog), storage)
        }
    };
    let reports = definition.configuration_report(registry, &inputs, file);
    Ok((
        PreparedRoleCatalog::Iceberg(Box::new(PreparedRoleIcebergCatalog {
            handle: inputs.handle().clone(),
            catalog,
            storage,
            parquet_use_column_index: inputs.parquet_use_column_index()?,
        })),
        reports,
    ))
}

fn prepare_paused_paimon(
    registry: &DeclarationRegistry,
    name: ConnectorInstanceId,
    mut properties: BTreeMap<String, RawProperty>,
    file: &Path,
) -> Result<(PreparedRoleCatalog, Vec<CatalogPropertyReport>)> {
    properties.remove("connector.name");
    let mut reports = Vec::new();
    let mut fact = CanonicalFactWriter::new("novarocks.catalog.static.paimon", 1);
    fact.sequence(properties.len());
    for (key, property) in &properties {
        let value = std::str::from_utf8(&property.value)
            .map_err(|_| anyhow!("Paimon property {key} requires valid text"))?;
        if registry.catalog_declaration("paimon", key).is_none() {
            bail!("Unsupported paused Paimon property {key}");
        }
        fact.text(key);
        // The paused provider retains its declaration for projection. It does
        // not resolve local warehouse references or obtain data credentials.
        let references = References::scan(value);
        let shape = match references.shape() {
            super::references::ReferenceShape::Literal => ReferenceUse::Literal,
            super::references::ReferenceShape::Whole => ReferenceUse::Whole,
            super::references::ReferenceShape::Mixed => ReferenceUse::Mixed,
        };
        let sensitive = shape != ReferenceUse::Literal;
        reports.push(catalog_property_report(
            registry,
            CatalogObservation {
                catalog: name.as_str(),
                connector: "paimon",
                key,
                source: Source {
                    purpose: FilePurpose::Catalog,
                    path: file.to_owned(),
                    key: Some(key.clone()),
                    line: Some(property.line),
                },
                runtime: if sensitive {
                    RuntimeState::Redacted
                } else {
                    RuntimeState::Effective(value.to_owned())
                },
                reference: Some(shape),
                sensitive,
            },
        ));
        let segments = references.segments().collect::<Vec<_>>();
        fact.sequence(segments.len());
        for segment in segments {
            match segment {
                ReferenceSegment::Literal(text) => {
                    fact.u32(0);
                    fact.text(text);
                }
                ReferenceSegment::Reference { namespace, key } => {
                    fact.u32(1);
                    fact.text(&namespace.to_ascii_lowercase());
                    fact.text(key);
                }
            }
        }
    }
    let handle = CatalogHandle::new(
        name,
        CatalogVersion::from_bytes(Sha256::digest(fact.finish()).into()),
    );
    let text = |key| {
        properties
            .get(key)
            .and_then(|item| std::str::from_utf8(&item.value).ok())
    };
    let configuration = prepare_paused_paimon_deployment(
        text(novarocks_paimon::role_binding::PAIMON_CATALOG_TYPE_KEY),
        text(novarocks_paimon::role_binding::PAIMON_WAREHOUSE_KEY),
    )?;
    Ok((
        PreparedRoleCatalog::PausedPaimon {
            handle,
            configuration,
        },
        reports,
    ))
}

#[cfg(test)]
mod tests;
