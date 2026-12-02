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
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use novarocks_spi::connector::ConnectorInstanceId;
use novarocks_types::ClusterRole;
use toml::Value;

use crate::effective_launch_config::sha256_bytes;

/// Exact role-local inputs owned by one generated READY fixture publication.
pub struct PublishedRoleCatalogs {
    frontend: PathBuf,
    backend: PathBuf,
    ecs_role_name: Option<String>,
}

impl PublishedRoleCatalogs {
    pub fn from_environment(env_file: &Path) -> Result<Self> {
        let frontend = std::env::var_os("NOVAROCKS_FE_CONFIG")
            .context("missing published NOVAROCKS_FE_CONFIG fixture config")?;
        let backend = std::env::var_os("NOVAROCKS_BE_CONFIG")
            .context("missing published NOVAROCKS_BE_CONFIG fixture config")?;
        Self::read(env_file, Path::new(&frontend), Path::new(&backend))
    }

    fn read(env_file: &Path, frontend: &Path, backend: &Path) -> Result<Self> {
        let env_file = env_file.canonicalize()?;
        let root = env_file.parent().context("fixture publication directory")?;
        let manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(root.join("manifest.json"))?)?;
        anyhow::ensure!(
            manifest["ready"] == true,
            "role catalogs require a READY publication"
        );
        anyhow::ensure!(
            manifest["runtime"]["publication_dir"]
                .as_str()
                .map(Path::new)
                == Some(root),
            "fixture manifest identifies a different publication"
        );
        let role_config = |role: &str, supplied: &Path| -> Result<PathBuf> {
            let expected = root.join("roles").join(role).join(format!("{role}.toml"));
            let declared = manifest["novarocks"][format!("{role}_config")]
                .as_str()
                .context("fixture publication omitted a role configuration")?;
            anyhow::ensure!(
                Path::new(declared) == expected
                    && supplied.canonicalize()? == expected
                    && expected.canonicalize()? == expected,
                "{role} config does not belong to the original fixture publication"
            );
            Ok(expected)
        };
        let ecs_role_name = if let Some(object_store) = manifest.get("object_store") {
            anyhow::ensure!(
                manifest.get("minio").is_none(),
                "fixture publication has multiple object-store authorities"
            );
            Some(
                object_store["config"]["role_name"]
                    .as_str()
                    .filter(|name| !name.is_empty())
                    .context("published ECS fixture omitted its role name")?
                    .to_owned(),
            )
        } else {
            anyhow::ensure!(
                manifest["minio"].is_object(),
                "fixture publication omitted its object-store authority"
            );
            None
        };
        Ok(Self {
            frontend: role_config("fe", frontend)?,
            backend: role_config("be", backend)?,
            ecs_role_name,
        })
    }

    pub fn is_node_local(&self) -> bool {
        self.ecs_role_name.is_some()
    }

    pub fn node_local_scope(&self, role: ClusterRole) -> Result<(&str, Vec<String>)> {
        let role_name = self
            .ecs_role_name
            .as_deref()
            .context("publication does not own ECS credentials")?;
        let role_config = match role {
            ClusterRole::Fe => &self.frontend,
            ClusterRole::Be => &self.backend,
        };
        // Both files have the same generated basename, under distinct role roots.
        let scope = role_config
            .parent()
            .context("published role configuration directory")?
            .join("novarocks/catalog-extensions/storage-scope.json");
        anyhow::ensure!(
            scope.canonicalize()? == scope,
            "published ECS scope leaves its role configuration directory"
        );
        let prefixes: Vec<String> = serde_json::from_slice(&std::fs::read(scope)?)?;
        anyhow::ensure!(
            !prefixes.is_empty() && prefixes.iter().all(|prefix| !prefix.is_empty()),
            "published ECS fixture scope is empty"
        );
        Ok((role_name, prefixes))
    }
}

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

#[cfg(test)]
mod published_role_catalog_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn publication_binds_each_role_to_its_own_directory_and_scope() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let env_file = root.join("env.sh");
        std::fs::write(&env_file, "").unwrap();
        let frontend = root.join("roles/fe/fe.toml");
        let backend = root.join("roles/be/be.toml");
        for (role, config) in [("fe", &frontend), ("be", &backend)] {
            let scopes = config
                .parent()
                .unwrap()
                .join("novarocks/catalog-extensions");
            std::fs::create_dir_all(&scopes).unwrap();
            std::fs::write(config, "[catalog]\nmanagement = \"static\"\n").unwrap();
            std::fs::write(
                scopes.join("storage-scope.json"),
                serde_json::to_vec(&[format!("s3://bucket/{role}")]).unwrap(),
            )
            .unwrap();
        }
        let manifest = root.join("manifest.json");
        std::fs::write(
            &manifest,
            serde_json::to_vec(&json!({
                "ready": true,
                "runtime": {"publication_dir": root},
                "novarocks": {"fe_config": frontend, "be_config": backend},
                "object_store": {"config": {"role_name": "fixture-role"}},
            }))
            .unwrap(),
        )
        .unwrap();
        let catalogs = PublishedRoleCatalogs::read(&env_file, &frontend, &backend).unwrap();
        assert!(catalogs.is_node_local());
        for (role, prefix) in [
            (ClusterRole::Fe, "s3://bucket/fe"),
            (ClusterRole::Be, "s3://bucket/be"),
        ] {
            let (name, prefixes) = catalogs.node_local_scope(role).unwrap();
            assert_eq!(name, "fixture-role");
            assert_eq!(prefixes, [prefix]);
        }
        assert!(PublishedRoleCatalogs::read(&env_file, &backend, &frontend).is_err());
        let outside = root.join("fe.toml");
        std::fs::write(&outside, "").unwrap();
        assert!(PublishedRoleCatalogs::read(&env_file, &outside, &backend).is_err());
    }
}
