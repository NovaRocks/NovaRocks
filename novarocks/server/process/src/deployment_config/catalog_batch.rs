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

use super::{DATA_SCOPE_FILE, METADATA_SCOPE_FILE, prepare_ecs_scopes};
use anyhow::{Context, Result, anyhow, bail};
use novarocks_catalog::{
    CatalogDesiredStateEntry, CatalogDesiredStateSnapshot, CatalogDesiredStateSourceMode,
};
use novarocks_cluster_types::ClusterRole;
use novarocks_config_value::parse_list;
use novarocks_connector_types::{
    CatalogHandle, CatalogManagementMode, CatalogName, CatalogVersion, ConnectorName,
};
use novarocks_execution_types::membership::CatalogManifest;
use novarocks_iceberg::catalog_config::declarations::{FS_CACHE_ENABLED, METADATA_CACHE_ENABLED};
use novarocks_iceberg::catalog_config::{
    IcebergCachePolicy, IcebergCatalogConfiguration, IcebergCatalogKind,
    PreparedIcebergRestDeployment,
};
use novarocks_paimon::hms::config as hms;
use novarocks_paimon::role_binding::{PausedPaimonDeployment, prepare_paused_paimon_deployment};
use novarocks_scalar_types::CanonicalFactWriter;
use novarocks_storage_deployment::{
    EcsStorageScopes, S3Deployment, S3DeploymentInput, prepare_s3_deployment,
};
use sha2::{Digest, Sha256};

use super::catalog_declaration::{
    PreparedIcebergDeclaration, prepare_iceberg_catalog_file, read_catalog_properties,
};
use super::catalog_files::{CatalogFiles, discover_static};
use super::declarations::DeclarationRegistry;
use super::properties::RawProperty;
use super::references::{EnvNamespaces, ReferenceSegment, References};
use super::report::{DefaultSource, DiagnosticKind, FilePurpose, RuntimeState};
use super::role_directory::{RoleDirectory, RolePath};

/// The complete catalog configuration admitted before starting a role.
#[derive(Clone)]
pub enum PreparedCatalogDeployment {
    Static(BTreeMap<CatalogName, PreparedRoleCatalog>),
    DevMemory,
}

impl PreparedCatalogDeployment {
    pub(crate) async fn install_storage(&mut self) -> Result<()> {
        if let Self::Static(catalogs) = self {
            for (name, entry) in catalogs {
                if let Some(storage) = entry.storage_mut() {
                    storage.install_storage().await.with_context(|| {
                        format!("prepare S3 storage for catalog {}", name.as_str())
                    })?;
                }
            }
        }
        Ok(())
    }

    pub fn mode(&self) -> CatalogManagementMode {
        match self {
            Self::Static(_) => CatalogManagementMode::Static,
            Self::DevMemory => CatalogManagementMode::DevMemory,
        }
    }

    /// The FE's public static enumeration uses the same names and versions
    /// as its private Connector lookups. No resolved setting enters it.
    pub fn static_desired_state_snapshot(&self) -> Result<Option<CatalogDesiredStateSnapshot>> {
        let Self::Static(catalogs) = self else {
            return Ok(None);
        };
        let entries = catalogs
            .values()
            .map(|catalog| {
                CatalogDesiredStateEntry::from_static_deployment(
                    catalog.handle().clone(),
                    catalog.connector_name(),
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
    Hive {
        storage: Option<Box<S3Deployment>>,
        handle: CatalogHandle,
        configuration: std::sync::Arc<novarocks_hive::properties::Config>,
    },
    MySql {
        handle: CatalogHandle,
        configuration: std::sync::Arc<novarocks_mysql::config::Config>,
    },
    Iceberg(Box<PreparedRoleIcebergCatalog>),
    PausedPaimon {
        handle: CatalogHandle,
        configuration: PausedPaimonDeployment,
    },
}

impl PreparedRoleCatalog {
    fn storage_mut(&mut self) -> Option<&mut S3Deployment> {
        match self {
            Self::Iceberg(iceberg) => iceberg.storage.as_mut(),
            Self::Hive { storage, .. } => storage.as_deref_mut(),
            Self::MySql { .. } | Self::PausedPaimon { .. } => None,
        }
    }

    pub fn handle(&self) -> &CatalogHandle {
        match self {
            Self::Iceberg(entry) => &entry.handle,
            Self::Hive { handle, .. }
            | Self::MySql { handle, .. }
            | Self::PausedPaimon { handle, .. } => handle,
        }
    }

    fn connector_name(&self) -> ConnectorName {
        let name = match self {
            Self::Iceberg(_) => "iceberg",
            Self::PausedPaimon { .. } => "paimon",
            Self::MySql { .. } => "mysql",
            Self::Hive { .. } => "hive",
        };
        ConnectorName::parse(name).expect("sealed catalog connector name")
    }
}

#[derive(Clone)]
pub struct PreparedRoleIcebergCatalog {
    pub access_control: Option<novarocks_access_control_rules::ConnectorPolicy>,
    pub handle: CatalogHandle,
    pub catalog: RoleIcebergCatalog,
    pub storage: Option<S3Deployment>,
    pub cache: novarocks_iceberg::catalog_config::IcebergCacheConfig,
    pub parquet_use_column_index: bool,
}

#[derive(Clone)]
pub enum RoleIcebergCatalog {
    Rest(Box<PreparedIcebergRestDeployment>),
    Hive(Option<Box<IcebergCatalogConfiguration>>),
    Glue(Option<Box<IcebergCatalogConfiguration>>),
}

/// Read the selected role's catalog deployment without starting a Connector.
pub(crate) fn prepare_role_catalogs(
    directory: &mut RoleDirectory,
    has_disk: bool,
) -> Result<PreparedCatalogDeployment> {
    let registry = directory.registry();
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
        prepare_static_catalogs(registry, role, has_disk, &files, namespaces, &mut lookup)
    };
    let (mut prepared, reports) =
        prepared.map_err(|error| visible_catalog_error(directory, path.as_ref(), error))?;
    if let PreparedCatalogDeployment::Static(entries) = &mut prepared {
        for entry in entries.values_mut() {
            let policy = match entry {
                PreparedRoleCatalog::Iceberg(catalog) => &mut catalog.access_control,
                PreparedRoleCatalog::Hive { configuration, .. } => {
                    &mut std::sync::Arc::make_mut(configuration).policy
                }
                _ => continue,
            };
            if let Some(novarocks_access_control_rules::ConnectorPolicy::File(config)) = policy {
                config.resolve_local_path(|path| directory.loader_path(path));
            }
        }
    }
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
        .map_or(DiagnosticKind::ConnectorConfiguration, |error| {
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

// The canonical key detects duplicate settings before resolving references.
// The spelling identifies the setter and its units at resolution time.
struct FrozenHiveProperty {
    spelling: String,
    value: String,
}

enum FrozenCatalog {
    Hive(
        BTreeMap<String, FrozenHiveProperty>,
        Option<EcsStorageScopes>,
        Vec<CatalogPropertyReport>,
    ),
    MySql(
        CanonicalFactWriter,
        BTreeMap<String, String>,
        Vec<CatalogPropertyReport>,
    ),
    Iceberg(PreparedIcebergDeclaration),
    Paimon(BTreeMap<String, String>, Vec<CatalogPropertyReport>),
}

fn prepare_static_catalogs(
    registry: &DeclarationRegistry,
    role: ClusterRole,
    has_disk: bool,
    files: &BTreeMap<CatalogName, CatalogFiles>,
    namespaces: &EnvNamespaces,
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
) -> Result<(PreparedCatalogDeployment, Vec<CatalogPropertyReport>)> {
    // Freeze and verify all declaration facts before looking up any role credentials.
    let origin = |name: &CatalogName, files: &CatalogFiles| {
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
                has_disk,
                namespaces,
                lookup,
                files.properties(),
            )
            .with_context(|| origin(name, files))?,
            FrozenCatalog::Paimon(values, rows) => {
                let entry = prepare_paimon(name.clone(), values, has_disk, namespaces, lookup)
                    .with_context(|| origin(name, files))?;
                (entry, rows)
            }
            FrozenCatalog::Hive(values, scopes, rows) => {
                let entry = prepare_hive(registry, name, role, values, scopes, namespaces, lookup)
                    .with_context(|| origin(name, files))?;
                (entry, rows)
            }
            FrozenCatalog::MySql(mut fact, values, rows) => {
                let configuration = prepare_mysql(values, namespaces, lookup)
                    .with_context(|| origin(name, files))?;
                // The same environment reference can name different request
                // keys on the two roles. Include the resolved public key names
                // in the generation, never the login or password they select.
                let keys = &configuration.credential_names;
                for key in [&keys.user, &keys.password].into_iter().flatten() {
                    fact.text(key);
                }
                let handle = CatalogHandle::new(
                    name.clone(),
                    CatalogVersion::from_bytes(Sha256::digest(fact.finish()).into()),
                );
                (
                    PreparedRoleCatalog::MySql {
                        handle,
                        configuration: std::sync::Arc::new(configuration),
                    },
                    rows,
                )
            }
        };
        reports.extend(rows);
        prepared.insert(name.clone(), entry);
    }
    Ok((PreparedCatalogDeployment::Static(prepared), reports))
}

pub(super) fn public_catalog_supported(registry: &DeclarationRegistry, connector: &str) -> bool {
    // The public file shares Trino spelling and is prepared by a shared connector.
    // Connector-only catalogs have a distinct directory.
    matches!(
        connector,
        novarocks_iceberg::CONNECTOR_NAME
            | novarocks_mysql::CONNECTOR_NAME
            | novarocks_hive::CONNECTOR_NAME
    ) && registry.catalog_owner(connector).is_some()
}

fn freeze_catalog(
    registry: &DeclarationRegistry,
    name: CatalogName,
    files: &CatalogFiles,
) -> Result<FrozenCatalog> {
    let properties = read_catalog_properties(files.properties())?;
    let connector = properties
        .get("connector.name")
        .and_then(|value| std::str::from_utf8(&value.value).ok())
        .ok_or_else(|| anyhow!("requires literal connector.name"))?;
    match connector {
        "hive" => {
            let CatalogFiles::Trino {
                properties: file,
                extension,
            } = files
            else {
                bail!("Hive requires a Trino-format catalog")
            };
            freeze_hive(registry, name, properties, file, extension.as_deref())
        }
        "mysql" => {
            if matches!(
                files,
                CatalogFiles::Trino {
                    extension: Some(_),
                    ..
                }
            ) {
                bail!("MySQL does not accept a catalog extension file")
            }
            freeze_mysql(registry, name, properties, files.properties())
        }
        "iceberg" => prepare_iceberg_catalog_file(registry, name, files, properties)
            .map(FrozenCatalog::Iceberg),
        "paimon" if matches!(files, CatalogFiles::NovaRocks { .. }) => {
            freeze_paimon(registry, name, properties, files.properties())
                .map(|(entry, rows)| FrozenCatalog::Paimon(entry, rows))
        }
        "paimon" => bail!("Paimon requires a NovaRocks catalog file"),
        _ => bail!("connector.name is not a supported catalog connector"),
    }
}

fn prepare_role_iceberg(
    definition: &PreparedIcebergDeclaration,
    registry: &DeclarationRegistry,
    role: ClusterRole,
    has_disk: bool,
    namespaces: &EnvNamespaces,
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
    file: &Path,
) -> Result<(PreparedRoleCatalog, Vec<CatalogPropertyReport>)> {
    let inputs = definition.resolve_with_namespaces(registry, role, namespaces, lookup)?;
    let (cache, policy) = definition.cache_config(&inputs, role, has_disk)?;
    let access_control = match role {
        ClusterRole::Coordinator => Some(
            novarocks_iceberg::catalog_config::declarations::access_control(|key| {
                inputs.for_connector(key).map(|value| value.value)
            })
            .map_err(|reason| anyhow!(reason))?,
        ),
        ClusterRole::Worker => None,
    };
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
        IcebergCatalogKind::Glue => (
            RoleIcebergCatalog::Glue(inputs.prepare_glue_control()?.map(Box::new)),
            inputs.prepare_storage()?,
        ),
        IcebergCatalogKind::Hive => (
            RoleIcebergCatalog::Hive(inputs.prepare_hms_control()?.map(Box::new)),
            inputs.prepare_storage()?,
        ),
    };
    let mut reports = definition.configuration_report(registry, &inputs, file);
    // A derived choice must not disclose a private switch.
    if !reports.iter().any(|row| {
        row.sensitive
            && matches!(
                row.property.property.as_str(),
                FS_CACHE_ENABLED | METADATA_CACHE_ENABLED
            )
    }) && let Some(row) = reports
        .iter_mut()
        .find(|row| row.property.property == FS_CACHE_ENABLED)
    {
        row.property.description = match policy {
            IcebergCachePolicy::Disk => "Selected file system cache manager: alluxio",
            IcebergCachePolicy::MetadataMemory => "Selected metadata cache manager: memory",
            IcebergCachePolicy::Direct => "No file system cache manager selected",
        };
    }
    Ok((
        PreparedRoleCatalog::Iceberg(Box::new(PreparedRoleIcebergCatalog {
            handle: inputs.handle().clone(),
            access_control,
            catalog,
            storage,
            cache,
            parquet_use_column_index: inputs.parquet_use_column_index()?,
        })),
        reports,
    ))
}

// Resolve aliases only in the selected connector. The single legacy timeout
// setter supplies both socket timers in Trino 484.
fn freeze_hive(
    registry: &DeclarationRegistry,
    name: CatalogName,
    mut properties: BTreeMap<String, RawProperty>,
    file: &Path,
    extension: Option<&Path>,
) -> Result<FrozenCatalog> {
    properties.remove("connector.name");
    let mut values = BTreeMap::new();
    let mut reports = Vec::new();
    let private = extension
        .map(read_catalog_properties)
        .transpose()?
        .unwrap_or_default();
    for (file, settings, is_extension) in [
        (file, properties, false),
        (extension.unwrap_or(file), private, true),
    ] {
        for (spelling, property) in &settings {
            if novarocks_hive::properties::extension(spelling) != is_extension {
                bail!(
                    "Hive property {spelling} is in the wrong file at line {}",
                    property.line
                );
            }
            let canonical = [spelling.as_str()];
            let keys = novarocks_hive::properties::targets(spelling).unwrap_or(&canonical);
            let value = std::str::from_utf8(&property.value)
                .map_err(|_| anyhow!("Hive property {spelling} requires valid text"))?;
            for &key in keys {
                let declaration = registry.catalog_declaration("hive", key).ok_or_else(|| {
                    anyhow!(
                        "Unsupported Hive property {spelling} at line {}",
                        property.line
                    )
                })?;
                if values
                    .insert(
                        key.to_owned(),
                        FrozenHiveProperty {
                            spelling: spelling.clone(),
                            value: value.to_owned(),
                        },
                    )
                    .is_some()
                {
                    bail!("Duplicate Hive property {key} at line {}", property.line)
                }
                let shape = match References::scan(value).shape() {
                    super::references::ReferenceShape::Literal => ReferenceUse::Literal,
                    super::references::ReferenceShape::Whole => ReferenceUse::Whole,
                    super::references::ReferenceShape::Mixed => ReferenceUse::Mixed,
                };
                let sensitive = declaration.sensitive || shape != ReferenceUse::Literal;
                reports.push(catalog_property_report(
                    registry,
                    CatalogObservation {
                        catalog: name.as_str(),
                        connector: "hive",
                        key,
                        source: Source {
                            purpose: FilePurpose::Catalog,
                            path: file.to_owned(),
                            key: Some(spelling.clone()),
                            line: Some(property.line),
                        },
                        runtime: if sensitive {
                            RuntimeState::Redacted
                        } else {
                            RuntimeState::Effective(novarocks_hive::properties::canonical_value(
                                spelling,
                                value.to_owned(),
                            )?)
                        },
                        reference: Some(shape),
                        sensitive,
                    },
                ));
            }
        }
    }
    let scopes = match (
        values.remove(METADATA_SCOPE_FILE),
        values.remove(DATA_SCOPE_FILE),
    ) {
        (None, None) => None,
        (Some(meta), Some(data)) => Some(prepare_ecs_scopes(
            extension.expect("extension properties"),
            &meta.value,
            &data.value,
        )?),
        _ => bail!("Hive ECS storage requires both metadata and data scope files"),
    };
    Ok(FrozenCatalog::Hive(values, scopes, reports))
}

fn prepare_hive(
    registry: &DeclarationRegistry,
    name: &CatalogName,
    role: ClusterRole,
    values: BTreeMap<String, FrozenHiveProperty>,
    scopes: Option<EcsStorageScopes>,
    namespaces: &EnvNamespaces,
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
) -> Result<PreparedRoleCatalog> {
    let coordinator = role == ClusterRole::Coordinator;
    let mut fact = CanonicalFactWriter::new("novarocks.catalog.static.hive", 1);
    let mut resolved = BTreeMap::new();
    // Compare the actual public values across roles, including values from
    // environment references. Workers never resolve coordinator credentials.
    for (key, FrozenHiveProperty { spelling, value }) in values {
        let local = registry
            .catalog_declaration("hive", &key)
            .expect("frozen declaration")
            .sensitive;
        if !coordinator && novarocks_hive::properties::FILE_SECURITY_KEYS.contains(&key.as_str()) {
            // Validate the set of properties on both roles. Only the coordinator
            // resolves rule inputs, which are absent from the shared manifest.
            resolved.insert(key, value);
            continue;
        }
        if local && key.starts_with("hive.") && !coordinator {
            continue;
        }
        let text = References::scan(&value)
            .resolve(namespaces, lookup)
            .map_err(|_| anyhow!("Cannot resolve Hive property {key}"))?
            .into_owned();
        let text = novarocks_hive::properties::canonical_value(&spelling, text)?;
        if !local {
            fact.text(&key);
            fact.text(&text);
        }
        resolved.insert(key, text);
    }
    if let Some(scopes) = &scopes {
        for scope in [&scopes.metadata, &scopes.data] {
            fact.sequence(scope.prefixes().len());
            for prefix in scope.prefixes() {
                fact.text(prefix.as_str());
            }
        }
    }
    let get = |key: &str| resolved.get(key).map(String::as_str);
    let boolean = |key: &str| {
        get(key)
            .map(|text| {
                novarocks_config_value::parse_boolean(text)
                    .map_err(|_| anyhow!("Invalid boolean for Hive property {key}"))
            })
            .transpose()
    };
    let storage = prepare_s3_deployment(S3DeploymentInput {
        role,
        enabled: boolean("fs.s3.enabled")?.unwrap_or(false),
        vended: false,
        rest_signing: false,
        endpoint: get("s3.endpoint"),
        region: get("s3.region"),
        protocol: get("s3.storage-protocol"),
        cross_region_access: boolean("s3.cross-region-access")?,
        path_style_access: boolean("s3.path-style-access")?,
        auth_type: get("s3.auth-type"),
        iam_role: get("s3.iam-role"),
        role_session_name: get("s3.role-session-name"),
        external_id: get("s3.external-id"),
        sts_endpoint: get("s3.sts.endpoint"),
        sts_region: get("s3.sts.region"),
        access_key: get("s3.aws-access-key"),
        secret_key: get("s3.aws-secret-key"),
        session_token: None,
        credential_source: get("s3.credential-source"),
        role_name: get("s3.role-name"),
        ecs_scopes: scopes.as_ref(),
    })?
    .map(Box::new);
    let configuration = novarocks_hive::properties::Config::parse(&resolved, coordinator)?;
    let handle = CatalogHandle::new(
        name.clone(),
        CatalogVersion::from_bytes(Sha256::digest(fact.finish()).into()),
    );
    Ok(PreparedRoleCatalog::Hive {
        storage,
        handle,
        configuration: std::sync::Arc::new(configuration),
    })
}

fn freeze_mysql(
    registry: &DeclarationRegistry,
    name: CatalogName,
    mut properties: BTreeMap<String, RawProperty>,
    file: &Path,
) -> Result<FrozenCatalog> {
    properties.remove("connector.name");
    let mut values = BTreeMap::new();
    let mut reports = Vec::new();
    let mut fact = CanonicalFactWriter::new("novarocks.catalog.static.mysql", 1);
    fact.sequence(properties.len());
    for (key, property) in &properties {
        let value = std::str::from_utf8(&property.value)
            .map_err(|_| anyhow!("MySQL property {key} requires valid text"))?;
        let declaration = registry
            .catalog_declaration("mysql", key)
            .ok_or_else(|| anyhow!("Unsupported MySQL property {key} at line {}", property.line))?;
        values.insert(key.clone(), value.to_owned());
        fact.text(key);
        let references = References::scan(value);
        let shape = match references.shape() {
            super::references::ReferenceShape::Literal => ReferenceUse::Literal,
            super::references::ReferenceShape::Whole => ReferenceUse::Whole,
            super::references::ReferenceShape::Mixed => ReferenceUse::Mixed,
        };
        let sensitive = declaration.sensitive || shape != ReferenceUse::Literal;
        reports.push(catalog_property_report(
            registry,
            CatalogObservation {
                catalog: name.as_str(),
                connector: "mysql",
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
                    // Secret values never contribute to the advertised generation.
                    if !declaration.sensitive || key == "connection-url" {
                        fact.text(text);
                    }
                }
                ReferenceSegment::Reference { namespace, key } => {
                    fact.u32(1);
                    fact.text(&namespace.to_ascii_lowercase());
                    fact.text(key);
                }
            }
        }
    }
    Ok(FrozenCatalog::MySql(fact, values, reports))
}

fn prepare_mysql(
    values: BTreeMap<String, String>,
    namespaces: &EnvNamespaces,
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
) -> Result<novarocks_mysql::config::Config> {
    let mut resolved = BTreeMap::new();
    for (key, value) in values {
        let text = References::scan(&value)
            .resolve(namespaces, lookup)
            .map_err(|_| anyhow!("Cannot resolve MySQL property {key}"))?;
        resolved.insert(key, text.into_owned());
    }
    novarocks_mysql::config::Config::parse(&resolved, |path| {
        let mut entries = read_catalog_properties(Path::new(path))
            .map_err(|_| anyhow!("Cannot read connection-credential-file"))?;
        let mut take = |key: &str| {
            entries
                .remove(key)
                .and_then(|entry| String::from_utf8(entry.value).ok())
                .ok_or_else(|| anyhow!("Invalid {key} in connection-credential-file"))
        };
        let user = take("connection-user")?;
        let password = take("connection-password")?;
        if !entries.is_empty() {
            bail!("Unexpected property in connection-credential-file")
        }
        Ok((user, novarocks_mysql::SecretValue::new(password)))
    })
}

fn freeze_paimon(
    registry: &DeclarationRegistry,
    name: CatalogName,
    mut properties: BTreeMap<String, RawProperty>,
    file: &Path,
) -> Result<(BTreeMap<String, String>, Vec<CatalogPropertyReport>)> {
    properties.remove("connector.name");
    let mut reports = Vec::new();
    let mut values = BTreeMap::new();
    for (key, property) in &properties {
        let value = std::str::from_utf8(&property.value)
            .map_err(|_| anyhow!("Paimon property {key} requires valid text"))?;
        if registry.catalog_declaration("paimon", key).is_none() {
            bail!("Unsupported Paimon property {key}");
        }
        if value.trim().is_empty() {
            bail!("Paimon property {key} must not be empty");
        }
        values.insert(key.clone(), value.to_owned());
        let references = References::scan(value);
        let shape = match references.shape() {
            super::references::ReferenceShape::Literal => ReferenceUse::Literal,
            super::references::ReferenceShape::Whole => ReferenceUse::Whole,
            super::references::ReferenceShape::Mixed => ReferenceUse::Mixed,
        };
        let sensitive = shape != ReferenceUse::Literal
            || is_paimon_secret(key)
            || matches!(key.as_str(), hms::USER | hms::URI);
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
    }
    hms::validate(&values).map_err(anyhow::Error::msg)?;
    if !projection_only(&values) {
        for key in [
            "fs.s3.enabled",
            "s3.endpoint",
            "s3.region",
            "s3.aws-access-key",
            "s3.aws-secret-key",
        ] {
            if !values.contains_key(key) {
                bail!("Missing Paimon property {key}");
            }
        }
        for key in ["fs.s3.enabled", "fs.cache.enabled", "s3.path-style-access"] {
            if let Some(text) = values.get(key)
                && matches!(
                    References::scan(text).shape(),
                    super::references::ReferenceShape::Literal
                )
            {
                paimon_flag(&values, key)?;
            }
        }
    }
    Ok((values, reports))
}

fn projection_only(values: &BTreeMap<String, String>) -> bool {
    values.len() == 2
        && values.get("warehouse").is_some_and(|value| {
            value.starts_with("file:")
                || matches!(
                    References::scan(value).shape(),
                    super::references::ReferenceShape::Whole
                )
        })
}

fn is_paimon_secret(key: &str) -> bool {
    matches!(key, "s3.aws-access-key" | "s3.aws-secret-key")
}

fn paimon_flag(values: &BTreeMap<String, String>, key: &str) -> Result<bool> {
    match values.get(key).map(|s| s.to_ascii_lowercase()).as_deref() {
        Some("true") => Ok(true),
        Some("false") | None if key != "fs.s3.enabled" => Ok(false),
        _ => bail!("Invalid or disabled Paimon property {key}"),
    }
}

fn prepare_paimon(
    name: CatalogName,
    mut values: BTreeMap<String, String>,
    has_disk: bool,
    namespaces: &EnvNamespaces,
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
) -> Result<PreparedRoleCatalog> {
    let mut fact = CanonicalFactWriter::new("novarocks.catalog.static.paimon", 2);
    fact.text(&values["paimon.catalog.type"]);
    let configuration = if projection_only(&values) {
        let projection = prepare_paused_paimon_deployment(
            Some(&values["paimon.catalog.type"]),
            Some(&values["warehouse"]),
        )?;
        fact.text("projection");
        fact.text(projection.warehouse());
        projection
    } else {
        for (key, value) in &mut values {
            if !is_paimon_secret(key) {
                *value = References::scan(value)
                    .resolve(namespaces, lookup)
                    .map_err(|_| anyhow!("Cannot resolve Paimon property {key}"))?
                    .into_owned();
            }
        }
        paimon_flag(&values, "fs.s3.enabled")?;
        let cache = paimon_flag(&values, "fs.cache.enabled")?;
        let path_style = paimon_flag(&values, "s3.path-style-access")?;
        if cache && !has_disk {
            bail!("Paimon fs.cache.enabled requires an alluxio manager");
        }
        let mut secret = |key: &str| -> Result<novarocks_fs::SecretValue> {
            let text = References::scan(&values[key])
                .resolve(namespaces, lookup)
                .map_err(|_| anyhow!("Cannot resolve Paimon property {key}"))?;
            Ok(novarocks_fs::SecretValue::new(text.into_owned()))
        };
        let storage = novarocks_paimon::access::Storage::new(
            &values["warehouse"],
            &values["s3.endpoint"],
            &values["s3.region"],
            path_style,
            secret("s3.aws-access-key")?,
            secret("s3.aws-secret-key")?,
            cache,
        )
        .map_err(|_| anyhow!("Invalid Paimon S3 warehouse, endpoint, region or credential pair"))?;
        fact.text("s3");
        fact.text(storage.warehouse());
        fact.text(storage.endpoint());
        fact.text(&values["s3.region"]);
        fact.u32(u32::from(path_style));
        fact.u32(u32::from(cache));
        let storage = match hms::Discovery::from_properties(&values).map_err(anyhow::Error::msg)? {
            None => storage,
            Some(service) => {
                fact.text(service.endpoint());
                fact.u32(u32::from(service.namespace().is_some()));
                if let Some(name) = service.namespace() {
                    fact.text(name);
                }
                storage.with_metastore(service)
            }
        };
        PausedPaimonDeployment::from_storage(storage)
    };
    let handle = CatalogHandle::new(
        name,
        CatalogVersion::from_bytes(Sha256::digest(fact.finish()).into()),
    );
    Ok(PreparedRoleCatalog::PausedPaimon {
        handle,
        configuration,
    })
}

#[cfg(test)]
mod tests;
