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
