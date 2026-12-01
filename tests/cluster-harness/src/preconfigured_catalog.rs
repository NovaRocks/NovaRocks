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

//! Static catalog snapshots authored by the test fixture owner.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use novarocks_catalog_application::{CatalogLogicalConfig, load_static_file_snapshot};
use novarocks_spi::connector::{
    CatalogCredentialBinding, CatalogCredentialMode, CatalogCredentialPurpose, ConnectorInstanceId,
    ConnectorProviderId, CredentialConsumerRole,
};
use serde::Serialize;
use toml::Value;

use crate::effective_launch_config::sha256_bytes;

const STATIC_CATALOG_VERSION: u8 = 3;

/// The exact declaration files authored for a role by its fixture owner.
#[derive(Clone)]
pub struct RoleCatalogFixture {
    pub name: String,
    pub properties: BTreeMap<String, String>,
    pub extension: Option<BTreeMap<String, String>>,
    pub trino_compatible: bool,
}

/// A frozen fixture directory whose sidecars accompany the role TOML.
pub struct PreparedRoleCatalogDirectory {
    root: PathBuf,
    sha256: String,
}

impl PreparedRoleCatalogDirectory {
    pub fn prepare(root: &Path, catalogs: &[RoleCatalogFixture]) -> Result<Self> {
        Self::prepare_with_scope_files(root, catalogs, &BTreeMap::new())
    }

    /// Copies the same immutable scope inputs beside each private declaration
    /// that may use them. The relative paths survive role rendering and restart.
    pub fn prepare_with_scope_files(
        root: &Path,
        catalogs: &[RoleCatalogFixture],
        scopes: &BTreeMap<String, Vec<String>>,
    ) -> Result<Self> {
        let root = std::path::absolute(root).context("resolve role fixture directory")?;
        let mut files = BTreeMap::new();
        let mut used = std::collections::BTreeSet::new();
        for fixture in catalogs {
            let name = ConnectorInstanceId::try_from_canonical(&fixture.name)?;
            let mut parts = Path::new(name.as_str()).components();
            anyhow::ensure!(
                matches!(parts.next(), Some(std::path::Component::Normal(part)) if part == name.as_str())
                    && parts.next().is_none(),
                "fixture catalog name must fit one path component"
            );
            anyhow::ensure!(used.insert(name.clone()), "duplicate fixture catalog name");
            let filename = format!("{}.properties", name.as_str());
            let parent = if fixture.trino_compatible {
                "catalog"
            } else {
                "novarocks/catalog"
            };
            if let Some(extension) = &fixture.extension {
                anyhow::ensure!(
                    fixture.trino_compatible,
                    "only a Trino fixture has an extension"
                );
                files.insert(
                    format!("novarocks/catalog-extensions/{filename}"),
                    java_properties(extension),
                );
            }
            files.insert(
                format!("{parent}/{filename}"),
                java_properties(&fixture.properties),
            );
        }
        for (name, prefixes) in scopes {
            anyhow::ensure!(
                !name.is_empty()
                    && name
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.'))
                    && name.ends_with(".json"),
                "fixture scope file requires one JSON filename"
            );
            let document = serde_json::to_string(prefixes)?;
            for directory in ["novarocks/catalog", "novarocks/catalog-extensions"] {
                files.insert(format!("{directory}/{name}"), document.clone());
            }
        }
        std::fs::create_dir(&root).context("create exclusive role fixture directory")?;
        std::fs::create_dir(root.join("catalog"))?;
        for (relative, text) in files {
            let path = root.join(&relative);
            std::fs::create_dir_all(path.parent().expect("fixture catalog has a parent"))?;
            std::fs::write(&path, &text)
                .with_context(|| format!("write role catalog fixture {}", path.display()))?;
        }
        let sha256 = Self::digest(&root)?;
        Ok(Self { root, sha256 })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    pub fn digest(root: &Path) -> Result<String> {
        let mut files = BTreeMap::new();
        for directory in [
            "catalog",
            "novarocks/catalog",
            "novarocks/catalog-extensions",
        ] {
            let entries = match std::fs::read_dir(root.join(directory)) {
                Ok(entries) => entries,
                Err(error)
                    if error.kind() == std::io::ErrorKind::NotFound && directory != "catalog" =>
                {
                    continue;
                }
                Err(error) => return Err(error).context("read prepared fixture catalog directory"),
            };
            for entry in entries {
                let entry = entry?;
                anyhow::ensure!(
                    entry.file_type()?.is_file(),
                    "prepared catalog inputs must be regular files"
                );
                let filename = entry
                    .file_name()
                    .into_string()
                    .map_err(|_| anyhow::anyhow!("prepared catalog filename must be UTF-8"))?;
                files.insert(
                    format!("{directory}/{filename}"),
                    std::fs::read(entry.path())?,
                );
            }
        }
        let mut canonical = Vec::new();
        for (relative, bytes) in files {
            for part in [relative.as_bytes(), bytes.as_slice()] {
                canonical.extend_from_slice(&(part.len() as u64).to_be_bytes());
                canonical.extend_from_slice(part);
            }
        }
        Ok(sha256_bytes(&canonical))
    }

    pub fn overlay(&self) -> Result<String> {
        self.apply_to_config("")
    }

    pub fn apply_to_config(&self, config: &str) -> Result<String> {
        let mut root = if config.trim().is_empty() {
            toml::Table::new()
        } else {
            toml::from_str(config)?
        };
        root.remove("catalog_source");
        if let Some(connector) = root.get_mut("connector").and_then(Value::as_table_mut) {
            connector.remove("credentials");
        }
        let directory = self.root.join("catalog");
        let directory = directory
            .to_str()
            .context("role fixture catalog directory must be UTF-8")?;
        let source = toml::Table::from_iter([
            ("management".into(), Value::String("static".into())),
            ("config_dir".into(), Value::String(directory.into())),
        ]);
        root.insert("catalog".into(), Value::Table(source));
        Ok(toml::to_string(&root)?)
    }
}

fn java_properties(properties: &BTreeMap<String, String>) -> String {
    let mut text = String::new();
    for (key, value) in properties {
        push_property_text(&mut text, key);
        text.push('=');
        push_property_text(&mut text, value);
        text.push('\n');
    }
    text
}

fn push_property_text(destination: &mut String, text: &str) {
    for unit in text.encode_utf16() {
        match unit {
            0x20 | 0x21 | 0x23 | 0x3a | 0x3d | 0x5c => {
                destination.push('\\');
                destination.push(char::from(unit as u8));
            }
            0x22..=0x7e => destination.push(char::from(unit as u8)),
            _ => write!(destination, "\\u{unit:04x}").expect("writing into a String cannot fail"),
        }
    }
}

pub struct PreconfiguredCatalog(CatalogLogicalConfig);

impl PreconfiguredCatalog {
    pub fn new(
        name: &str,
        provider: &str,
        properties: BTreeMap<String, String>,
        credential_bindings: Vec<CatalogCredentialBinding>,
    ) -> Result<Self> {
        Ok(Self(CatalogLogicalConfig::try_new(
            ConnectorInstanceId::parse(name)?,
            ConnectorProviderId::parse(provider)?,
            name,
            properties.into_iter().collect(),
            credential_bindings,
            STATIC_CATALOG_VERSION,
        )?))
    }
}

// Design: ADR-0283 (docs/adr/ADR-0283-bind-test-catalogs-before-fe-startup.md)
/// One immutable fixture input shared by managed roles and external launchers.
pub struct PreconfiguredCatalogSnapshot {
    path: PathBuf,
    sha256: String,
}

impl PreconfiguredCatalogSnapshot {
    pub fn prepare(path: &Path, catalogs: &[PreconfiguredCatalog]) -> Result<Self> {
        let mut catalogs: Vec<_> = catalogs.iter().map(|catalog| &catalog.0).collect();
        catalogs.sort_by(|left, right| left.instance_id().cmp(right.instance_id()));
        let bytes = toml::to_string(&StaticCatalogFile {
            format_version: STATIC_CATALOG_VERSION,
            catalogs: catalogs.into_iter().map(StaticCatalog::from).collect(),
        })
        .context("serialize fixture catalog snapshot")?;

        let path = std::path::absolute(path).context("resolve fixture catalog snapshot path")?;
        let parent = path
            .parent()
            .context("fixture snapshot requires a parent")?;
        let mut staged =
            tempfile::NamedTempFile::new_in(parent).context("stage fixture catalog snapshot")?;
        staged
            .write_all(bytes.as_bytes())
            .context("write fixture catalog snapshot")?;
        load_static_file_snapshot(staged.path()).context("validate fixture catalog snapshot")?;
        staged
            .persist_noclobber(&path)
            .with_context(|| format!("publish fixture catalog snapshot {}", path.display()))?;

        Ok(Self {
            path,
            sha256: sha256_bytes(bytes.as_bytes()),
        })
    }

    pub fn sha256(&self) -> &str {
        &self.sha256
    }

    pub fn fe_overlay(&self) -> Result<String> {
        self.apply_to_fe_config("")
    }

    pub fn apply_to_fe_config(&self, config: &str) -> Result<String> {
        let mut root = if config.trim().is_empty() {
            toml::Table::new()
        } else {
            toml::from_str::<toml::Table>(config).context("parse fixture FE config")?
        };
        let path = self
            .path
            .to_str()
            .context("fixture catalog snapshot path must be UTF-8")?;
        root.insert(
            "catalog_source".into(),
            Value::Table(toml::Table::from_iter([
                ("mode".into(), Value::String("static-file".into())),
                ("static_file_path".into(), Value::String(path.into())),
            ])),
        );
        toml::to_string(&root).context("serialize fixture FE config")
    }
}

#[derive(Serialize)]
struct StaticCatalogFile<'a> {
    format_version: u8,
    catalogs: Vec<StaticCatalog<'a>>,
}

#[derive(Serialize)]
struct StaticCatalog<'a> {
    instance_id: &'a str,
    provider_id: &'a str,
    display_name: &'a str,
    config_format_version: u8,
    credential_bindings: Vec<StaticCredentialBinding<'a>>,
    properties: BTreeMap<&'a str, &'a str>,
}

impl<'a> From<&'a CatalogLogicalConfig> for StaticCatalog<'a> {
    fn from(catalog: &'a CatalogLogicalConfig) -> Self {
        Self {
            instance_id: catalog.instance_id().as_str(),
            provider_id: catalog.provider_id().as_str(),
            display_name: catalog.display_name(),
            config_format_version: catalog.config_format_version(),
            credential_bindings: catalog
                .credential_bindings()
                .iter()
                .map(Into::into)
                .collect(),
            properties: catalog
                .durable_properties()
                .iter()
                .map(|(key, value)| (key.as_str(), value.as_str()))
                .collect(),
        }
    }
}

#[derive(Serialize)]
struct StaticCredentialBinding<'a> {
    purpose: &'static str,
    consumer_role: &'static str,
    mode: &'static str,
    name: Option<&'a str>,
    generation: Option<&'a str>,
}

impl<'a> From<&'a CatalogCredentialBinding> for StaticCredentialBinding<'a> {
    fn from(binding: &'a CatalogCredentialBinding) -> Self {
        let purpose = match binding.purpose() {
            CatalogCredentialPurpose::CatalogControl => "catalog-control",
            CatalogCredentialPurpose::ObjectStoreData => "object-store-data",
            CatalogCredentialPurpose::ObjectStoreMetadata => "object-store-metadata",
            CatalogCredentialPurpose::DataCredentialVending => "data-credential-vending",
        };
        let consumer_role = match binding.consumer_role() {
            CredentialConsumerRole::Frontend => "frontend",
            CredentialConsumerRole::Backend => "backend",
            CredentialConsumerRole::FrontendAndBackend => "frontend-and-backend",
        };
        let (mode, name, generation) = match binding.mode() {
            CatalogCredentialMode::Static(reference) => (
                "static",
                Some(reference.name()),
                Some(reference.generation()),
            ),
            CatalogCredentialMode::NodeLocal(reference) => (
                "node-local",
                Some(reference.name()),
                Some(reference.generation()),
            ),
            CatalogCredentialMode::Vended => ("vended", None, None),
        };
        Self {
            purpose,
            consumer_role,
            mode,
            name,
            generation,
        }
    }
}
