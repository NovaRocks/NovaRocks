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

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};
use novarocks_catalog_application::{
    CatalogDesiredStateEntry, CatalogDesiredStateSnapshot, CatalogDesiredStateSourceMode,
};
use novarocks_connector_contract::{
    CatalogHandle, CatalogManagementMode, CatalogVersion, ConnectorInstanceId, ConnectorProviderId,
};
use novarocks_connector_iceberg::catalog_config::{
    IcebergCatalogConfiguration, IcebergCatalogKind, IcebergS3Deployment,
    PreparedIcebergRestDeployment,
};
use novarocks_connector_paimon::role_binding::{
    PausedPaimonDeployment, prepare_paused_paimon_deployment,
};
use novarocks_execution_contract::membership::CatalogManifest;
use novarocks_type_contract::CanonicalFactWriter;
use novarocks_types::ClusterRole;
use sha2::{Digest, Sha256};

use super::catalog_declaration::{prepare_iceberg_catalog_file, read_catalog_properties};
use super::catalog_files::{CatalogDeploymentConfig, CatalogDeploymentFiles, CatalogFiles};
use super::declarations::DeclarationRegistry;
use super::properties::RawProperty;
use super::references::{ReferenceSegment, References};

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
}

#[derive(Clone)]
pub enum RoleIcebergCatalog {
    Rest(Box<PreparedIcebergRestDeployment>),
    Hive(Option<IcebergCatalogConfiguration>),
    Hadoop(IcebergCatalogConfiguration),
}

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
        let registry = DeclarationRegistry::trino_484(&[])?;
        let mut environment = BTreeMap::new();
        let mut lookup_once = |key: &str| {
            environment
                .entry(key.to_owned())
                .or_insert_with(|| lookup(key))
                .clone()
        };
        let mut prepared = BTreeMap::new();
        for (name, files) in files {
            let entry = prepare_catalog_entry(
                &registry,
                role,
                name.clone(),
                &files,
                namespaces,
                &mut lookup_once,
            )
            .with_context(|| {
                format!(
                    "{role:?} catalog {} in {}",
                    name.as_str(),
                    files.properties().display()
                )
            })?;
            prepared.insert(name, entry);
        }
        Ok(PreparedCatalogDeployment::Static(prepared))
    }
}

fn prepare_catalog_entry(
    registry: &DeclarationRegistry,
    role: ClusterRole,
    name: ConnectorInstanceId,
    files: &CatalogFiles,
    namespaces: Option<&[u8]>,
    lookup: &mut impl FnMut(&str) -> Option<OsString>,
) -> Result<PreparedRoleCatalog> {
    let properties = read_catalog_properties(files.properties())?;
    let connector = properties
        .get("connector.name")
        .and_then(|value| std::str::from_utf8(&value.value).ok())
        .ok_or_else(|| anyhow!("requires literal connector.name"))?;
    match connector {
        "iceberg" => {
            let definition = prepare_iceberg_catalog_file(registry, name, files, properties)?;
            let inputs = definition.resolve_role_inputs(registry, role, namespaces, lookup)?;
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
            Ok(PreparedRoleCatalog::Iceberg(Box::new(
                PreparedRoleIcebergCatalog {
                    handle: inputs.handle().clone(),
                    catalog,
                    storage,
                },
            )))
        }
        "paimon" if matches!(files, CatalogFiles::NovaRocks { .. }) => {
            prepare_paused_paimon(name, properties)
        }
        "paimon" => bail!("Paimon requires a NovaRocks catalog file"),
        _ => bail!("connector.name is not a supported catalog provider"),
    }
}

fn prepare_paused_paimon(
    name: ConnectorInstanceId,
    mut properties: BTreeMap<String, RawProperty>,
) -> Result<PreparedRoleCatalog> {
    properties.remove("connector.name");
    let mut fact = CanonicalFactWriter::new("novarocks.catalog.static.paimon", 1);
    fact.sequence(properties.len());
    for (key, property) in &properties {
        let value = std::str::from_utf8(&property.value)
            .map_err(|_| anyhow!("Paimon property {key} requires valid text"))?;
        if !matches!(key.as_str(), "paimon.catalog.type" | "warehouse") {
            bail!("Unsupported paused Paimon property {key}");
        }
        fact.text(key);
        // The paused provider retains its declaration for projection. It does
        // not resolve local warehouse references or obtain data credentials.
        let references = References::scan(value);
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
    let configuration =
        prepare_paused_paimon_deployment(text("paimon.catalog.type"), text("warehouse"))?;
    Ok(PreparedRoleCatalog::PausedPaimon {
        handle,
        configuration,
    })
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    fn write(root: &Path, relative: &str, properties: &str) {
        let path = root.join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, properties).unwrap();
    }

    #[test]
    fn prepares_both_roles_from_one_set_of_catalog_definitions() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        let rest = concat!(
            "connector.name=iceberg\n",
            "iceberg.catalog.type=REST\n",
            "iceberg.rest-catalog.uri=${ENV:ENDPOINT}\n",
        );
        write(dir, "catalog/a.properties", rest);
        write(dir, "catalog/b.properties", rest);
        write(
            dir,
            "novarocks/catalog/lake.properties",
            "connector.name=paimon\npaimon.catalog.type=filesystem\nwarehouse=${ENV:PAUSED}\n",
        );
        let config = CatalogDeploymentConfig::default();
        let mut lookups = Vec::new();
        let fe = config
            .prepare_with_env(ClusterRole::Fe, &dir.join("fe.toml"), None, |key| {
                lookups.push(key.to_owned());
                Some("https://rest.example".into())
            })
            .unwrap();
        assert_eq!(lookups, ["ENDPOINT"]);
        let be = config
            .prepare_with_env(ClusterRole::Be, &dir.join("be.toml"), None, |_| {
                panic!("data-only BE opened a REST or paused Paimon input")
            })
            .unwrap();
        assert_eq!(fe.mode(), CatalogManagementMode::Static);
        let snapshot = fe.static_desired_state_snapshot().unwrap().unwrap();
        let public = snapshot.catalog_properties().unwrap();
        assert_eq!(public.len(), 3);
        assert!(public.iter().all(|entry| {
            entry.execution_properties().is_empty() && entry.credential_bindings().is_empty()
        }));
        let public_manifest = CatalogManifest::try_from_handles(
            public.into_iter().map(|entry| entry.handle().clone()),
        )
        .unwrap();
        assert_eq!(public_manifest.root(), be.manifest().unwrap().root());
        let (PreparedCatalogDeployment::Static(fe), PreparedCatalogDeployment::Static(be)) =
            (fe, be)
        else {
            panic!("expected static catalogs")
        };
        assert_eq!(
            fe.values()
                .map(PreparedRoleCatalog::handle)
                .collect::<Vec<_>>(),
            be.values()
                .map(PreparedRoleCatalog::handle)
                .collect::<Vec<_>>()
        );
        let name = ConnectorInstanceId::try_from_canonical("lake").unwrap();
        let PreparedRoleCatalog::PausedPaimon { configuration, .. } = &fe[&name] else {
            panic!("expected the paused catalog")
        };
        assert_eq!(configuration.warehouse(), "${ENV:PAUSED}");
    }

    #[test]
    fn rejects_the_batch_before_a_valid_hadoop_definition_can_create_its_warehouse() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        let warehouse = dir.join("warehouse");
        write(
            dir,
            "novarocks/catalog/a.properties",
            &format!(
                "connector.name=iceberg\niceberg.catalog.type=hadoop\niceberg.catalog.warehouse={}\n",
                warehouse.display()
            ),
        );
        write(
            dir,
            "catalog/z.properties",
            "connector.name=iceberg\niceberg.catalog.type=REST\niceberg.rest-catalog.uri=invalid\n",
        );
        let error = CatalogDeploymentConfig::default()
            .prepare_with_env(ClusterRole::Fe, &dir.join("fe.toml"), None, |_| {
                panic!("literal configuration must not look up environment")
            })
            .err()
            .unwrap();
        let error = format!("{error:#}");
        assert!(error.contains("z.properties"));
        assert!(error.contains("iceberg.rest-catalog.uri"));
        assert!(!warehouse.exists());
    }

    #[test]
    fn public_paimon_files_are_rejected() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path();
        write(
            dir,
            "catalog/lake.properties",
            "connector.name=paimon\npaimon.catalog.type=filesystem\nwarehouse=file:///warehouse\n",
        );
        let failure = CatalogDeploymentConfig::default()
            .prepare_with_env(ClusterRole::Fe, &dir.join("fe.toml"), None, |_| None)
            .err()
            .unwrap();
        assert!(format!("{failure:#}").contains("Paimon requires a NovaRocks catalog file"));
    }
}
