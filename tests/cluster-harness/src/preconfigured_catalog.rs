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
    backends: [PathBuf; 3],
    oss: Option<PublishedOssStorage>,
}

struct PublishedOssStorage {
    role_name: String,
    native_endpoint: String,
    conditional_create: bool,
}

impl PublishedRoleCatalogs {
    pub fn from_environment(env_file: &Path) -> Result<Self> {
        let role_input = |name| {
            std::env::var_os(name)
                .map(PathBuf::from)
                .with_context(|| format!("missing published {name} fixture directory"))
        };
        let frontend = role_input("NOVAROCKS_FE_ETC_DIR")?;
        let backends = [
            role_input("NOVAROCKS_BE_ETC_DIR")?,
            role_input("NOVAROCKS_BE1_ETC_DIR")?,
            role_input("NOVAROCKS_BE2_ETC_DIR")?,
        ];
        Self::read(
            env_file,
            &frontend,
            backends.each_ref().map(PathBuf::as_path),
        )
    }

    fn read(env_file: &Path, frontend: &Path, backends: [&Path; 3]) -> Result<Self> {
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
            let expected = root.join("roles").join(role);
            let declared = manifest["novarocks"]["role_etc_dirs"][role]
                .as_str()
                .context("fixture publication omitted a role directory")?;
            anyhow::ensure!(
                Path::new(declared) == expected
                    && supplied.canonicalize()? == expected
                    && expected.canonicalize()? == expected
                    && expected.join("config.properties").is_file(),
                "{role} directory does not belong to the original fixture publication"
            );
            Ok(expected)
        };
        let oss = if let Some(object_store) = manifest.get("object_store") {
            anyhow::ensure!(
                manifest.get("minio").is_none(),
                "fixture publication has multiple object-store authorities"
            );
            let conditional_create = match object_store["bucket_preflight"]["decision"].as_str() {
                Some("DeclareConditionalCreate") => true,
                Some("WithholdConditionalCreate") => false,
                _ => anyhow::bail!("published ECS fixture omitted the bucket preflight decision"),
            };
            Some(PublishedOssStorage {
                role_name: object_store["config"]["role_name"]
                    .as_str()
                    .filter(|name| !name.is_empty())
                    .context("published ECS fixture omitted its role name")?
                    .to_owned(),
                native_endpoint: object_store["native_endpoint"]
                    .as_str()
                    .filter(|endpoint| !endpoint.is_empty())
                    .context("published ECS fixture omitted its native OSS endpoint")?
                    .to_owned(),
                conditional_create,
            })
        } else {
            anyhow::ensure!(
                manifest["minio"].is_object(),
                "fixture publication omitted its object-store authority"
            );
            None
        };
        Ok(Self {
            frontend: role_config("fe", frontend)?,
            backends: [
                role_config("be0", backends[0])?,
                role_config("be1", backends[1])?,
                role_config("be2", backends[2])?,
            ],
            oss,
        })
    }

    pub fn is_node_local(&self) -> bool {
        self.oss.is_some()
    }

    pub fn require_oss_storage(
        &self,
        native_endpoint: &str,
        conditional_create: bool,
    ) -> Result<()> {
        let oss = self
            .oss
            .as_ref()
            .context("publication does not own OSS storage")?;
        anyhow::ensure!(
            oss.native_endpoint == native_endpoint && oss.conditional_create == conditional_create,
            "native OSS storage configuration differs from the READY fixture publication"
        );
        Ok(())
    }

    pub fn node_local_scope(&self, role: ClusterRole) -> Result<(&str, Vec<String>)> {
        let role_name = self
            .oss
            .as_ref()
            .context("publication does not own ECS credentials")?
            .role_name
            .as_str();
        let directories: &[PathBuf] = match role {
            ClusterRole::Fe => std::slice::from_ref(&self.frontend),
            ClusterRole::Be => self.backends.as_slice(),
        };
        let read_scope = |role_directory: &Path| -> Result<Vec<String>> {
            let scope = role_directory.join("novarocks/catalog-extensions/storage-scope.json");
            anyhow::ensure!(
                scope.canonicalize()? == scope,
                "published ECS scope leaves its role directory"
            );
            let prefixes: Vec<String> = serde_json::from_slice(&std::fs::read(scope)?)?;
            anyhow::ensure!(
                !prefixes.is_empty() && prefixes.iter().all(|prefix| !prefix.is_empty()),
                "published ECS fixture scope is empty"
            );
            Ok(prefixes)
        };
        let prefixes = read_scope(&directories[0])?;
        for directory in &directories[1..] {
            anyhow::ensure!(
                read_scope(directory)? == prefixes,
                "published backend scopes differ for a shared SQL fixture"
            );
        }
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

/// A frozen fixture directory whose declarations accompany the role properties.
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

/// Bind the authored role settings and any selected catalog declaration files.
/// Credential references remain in their original authored form here.
pub fn role_directory_digest(root: &Path) -> Result<String> {
    let mut canonical = Vec::new();
    let mut append = |name: &str, content: &[u8]| {
        for part in [name.as_bytes(), content] {
            canonical.extend_from_slice(&(part.len() as u64).to_be_bytes());
            canonical.extend_from_slice(part);
        }
    };
    for (name, required) in [
        ("config.properties", true),
        ("node.properties", false),
        ("novarocks.properties", false),
        ("log.properties", false),
        ("jvm.config", false),
        ("secrets.toml", false),
        ("catalog-store.properties", false),
    ] {
        match std::fs::read(root.join(name)) {
            Ok(content) => append(name, &content),
            Err(error) if !required && error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).with_context(|| format!("read role input {name}")),
        }
    }
    if root.join("catalog").is_dir() {
        let catalog = PreparedRoleCatalogDirectory::digest(root)?;
        append("catalog", catalog.as_bytes());
    }
    Ok(sha256_bytes(&canonical))
}

pub fn java_properties(properties: &BTreeMap<String, String>) -> String {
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

/// Escape a Launcher node-property value while preserving its UTF-8 bytes.
pub fn launcher_property_value(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
        .replace('\t', "\\t")
        .replace('\u{0c}', "\\f")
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
        let frontend = root.join("roles/fe");
        let backends = ["be0", "be1", "be2"].map(|name| root.join("roles").join(name));
        for (role, directory) in
            std::iter::once(("fe", &frontend)).chain(backends.iter().map(|path| ("be", path)))
        {
            let scopes = directory.join("novarocks/catalog-extensions");
            std::fs::create_dir_all(&scopes).unwrap();
            std::fs::write(
                directory.join("config.properties"),
                "catalog.management=static\n",
            )
            .unwrap();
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
                "novarocks": {"role_etc_dirs": {"fe":frontend,"be0":backends[0],"be1":backends[1],"be2":backends[2]}},
                "object_store": {
                    "config": {"role_name": "fixture-role"},
                    "native_endpoint": "https://oss-cn-beijing-internal.aliyuncs.com",
                    "bucket_preflight": {"decision": "WithholdConditionalCreate"}
                },
            })).unwrap(),
        ).unwrap();
        let backend_paths = backends.each_ref().map(PathBuf::as_path);
        let catalogs = PublishedRoleCatalogs::read(&env_file, &frontend, backend_paths).unwrap();
        assert!(catalogs.is_node_local());
        let native = "https://oss-cn-beijing-internal.aliyuncs.com";
        assert!(catalogs.require_oss_storage(native, false).is_ok());
        assert!(catalogs.require_oss_storage(native, true).is_err());
        assert!(
            catalogs
                .require_oss_storage("https://s3.oss-cn-beijing-internal.aliyuncs.com", false)
                .is_err()
        );
        for (role, prefix) in [
            (ClusterRole::Fe, "s3://bucket/fe"),
            (ClusterRole::Be, "s3://bucket/be"),
        ] {
            let (name, prefixes) = catalogs.node_local_scope(role).unwrap();
            assert_eq!(name, "fixture-role");
            assert_eq!(prefixes, [prefix]);
        }
        assert!(PublishedRoleCatalogs::read(&env_file, &backends[0], backend_paths).is_err());
        assert!(
            PublishedRoleCatalogs::read(
                &env_file,
                &frontend,
                [&backends[0], &backends[0], &backends[2]]
            )
            .is_err()
        );
        let outside = root.join("outside");
        std::fs::create_dir(&outside).unwrap();
        assert!(PublishedRoleCatalogs::read(&env_file, &outside, backend_paths).is_err());
    }
}
