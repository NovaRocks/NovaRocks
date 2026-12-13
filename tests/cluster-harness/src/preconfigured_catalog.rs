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

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use crate::{CrossProcessConfigOverlay, RoleTarget};
use anyhow::{Context, Result};
use novarocks_cluster_types::ClusterRole;
use novarocks_connector_types::ConnectorInstanceId;

use crate::effective_launch_config::sha256_bytes;

pub const PUBLISHED_ROLE_DIRECTORY_ENVS: [&str; 4] = [
    "NOVAROCKS_COORDINATOR_ETC_DIR",
    "NOVAROCKS_WORKER_ETC_DIR",
    "NOVAROCKS_WORKER1_ETC_DIR",
    "NOVAROCKS_WORKER2_ETC_DIR",
];

/// Exact role-local inputs owned by one generated READY fixture publication.
pub struct PublishedRoleCatalogs {
    coordinator: PathBuf,
    backends: [PathBuf; 3],
    oss: Option<PublishedOssStorage>,
}

struct PublishedOssStorage {
    role_name: String,
    native_endpoint: String,
}

impl PublishedRoleCatalogs {
    pub fn from_environment(env_file: &Path) -> Result<Self> {
        let role_input = |name| {
            std::env::var_os(name)
                .map(PathBuf::from)
                .with_context(|| format!("missing published {name} fixture directory"))
        };
        let [coordinator, worker0, worker1, worker2] = PUBLISHED_ROLE_DIRECTORY_ENVS;
        let coordinator = role_input(coordinator)?;
        let backends = [
            role_input(worker0)?,
            role_input(worker1)?,
            role_input(worker2)?,
        ];
        Self::read(
            env_file,
            &coordinator,
            backends.each_ref().map(PathBuf::as_path),
        )
    }

    fn read(env_file: &Path, coordinator: &Path, backends: [&Path; 3]) -> Result<Self> {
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
            })
        } else {
            anyhow::ensure!(
                manifest["minio"].is_object(),
                "fixture publication omitted its object-store authority"
            );
            None
        };
        Ok(Self {
            coordinator: role_config("coordinator", coordinator)?,
            backends: [
                role_config("worker0", backends[0])?,
                role_config("worker1", backends[1])?,
                role_config("worker2", backends[2])?,
            ],
            oss,
        })
    }

    /// Read explicit role directories generated for a documented OSS endpoint.
    pub fn from_directories(
        coordinator: &Path,
        backends: [&Path; 3],
        oss_role_name: &str,
        native_endpoint: &str,
    ) -> Result<Self> {
        anyhow::ensure!(
            !oss_role_name.is_empty() && !native_endpoint.is_empty(),
            "the OSS fixture requires a role name and native endpoint"
        );
        let check_role = |directory: &Path, coordinator: bool| -> Result<PathBuf> {
            let directory = directory.canonicalize()?;
            for (relative, required) in [
                (
                    "config.properties",
                    vec![format!("coordinator={coordinator}")],
                ),
                (
                    "catalog/ice_rest.properties",
                    vec![format!("s3.endpoint={native_endpoint}")],
                ),
                (
                    "novarocks/catalog-extensions/ice_rest.properties",
                    vec![
                        "s3.storage-protocol=oss".to_owned(),
                        "s3.credential-source=aliyun-ecs-ram-role".to_owned(),
                        format!("s3.role-name={oss_role_name}"),
                        "s3.metadata.scope-prefixes-file=storage-scope.json".to_owned(),
                        "s3.data.scope-prefixes-file=storage-scope.json".to_owned(),
                    ],
                ),
            ] {
                let path = directory.join(relative);
                anyhow::ensure!(
                    path.canonicalize()? == path,
                    "role configuration leaves its directory: {}",
                    path.display()
                );
                let properties = std::fs::read_to_string(&path)?;
                for property in required {
                    anyhow::ensure!(
                        properties.lines().any(|line| line == property),
                        "{} does not declare the configured OSS fixture property {property}",
                        path.display()
                    );
                }
            }
            Ok(directory)
        };
        let coordinator = check_role(coordinator, true)?;
        let [worker0, worker1, worker2] = backends;
        let backends = [
            check_role(worker0, false)?,
            check_role(worker1, false)?,
            check_role(worker2, false)?,
        ];
        anyhow::ensure!(
            std::iter::once(&coordinator)
                .chain(&backends)
                .collect::<BTreeSet<_>>()
                .len()
                == 4,
            "the coordinator and workers require distinct role directories"
        );
        Ok(Self {
            coordinator,
            backends,
            oss: Some(PublishedOssStorage {
                role_name: oss_role_name.to_owned(),
                native_endpoint: native_endpoint.to_owned(),
            }),
        })
    }

    pub fn is_node_local(&self) -> bool {
        self.oss.is_some()
    }

    pub fn require_oss_storage(&self, native_endpoint: &str) -> Result<()> {
        let oss = self
            .oss
            .as_ref()
            .context("publication does not own OSS storage")?;
        anyhow::ensure!(
            oss.native_endpoint == native_endpoint,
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
            ClusterRole::Coordinator => std::slice::from_ref(&self.coordinator),
            ClusterRole::Worker => self.backends.as_slice(),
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

    pub fn apply_to_overlay(&self, overlay: &mut CrossProcessConfigOverlay, target: RoleTarget) {
        overlay.install_catalogs(target, self.root.clone());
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
    fn documented_role_directories_bind_the_configured_oss_endpoint_and_role_scopes() {
        const ENDPOINT: &str = "https://oss-cn-beijing-internal.aliyuncs.com";
        let root = tempfile::tempdir().unwrap();
        let coordinator = root.path().join("coordinator");
        let workers = ["worker0", "worker1", "worker2"].map(|name| root.path().join(name));
        for (directory, is_coordinator, scope) in
            std::iter::once((&coordinator, true, "s3://bucket/metadata"))
                .chain(workers.iter().map(|path| (path, false, "s3://bucket/data")))
        {
            let catalog = directory.join("catalog");
            let extensions = directory.join("novarocks/catalog-extensions");
            std::fs::create_dir_all(&catalog).unwrap();
            std::fs::create_dir_all(&extensions).unwrap();
            std::fs::write(
                directory.join("config.properties"),
                format!("coordinator={is_coordinator}\n"),
            )
            .unwrap();
            std::fs::write(
                catalog.join("ice_rest.properties"),
                format!("s3.endpoint={ENDPOINT}\n"),
            )
            .unwrap();
            std::fs::write(
                extensions.join("ice_rest.properties"),
                concat!(
                    "s3.storage-protocol=oss\n",
                    "s3.credential-source=aliyun-ecs-ram-role\n",
                    "s3.role-name=fixture-role\n",
                    "s3.metadata.scope-prefixes-file=storage-scope.json\n",
                    "s3.data.scope-prefixes-file=storage-scope.json\n",
                ),
            )
            .unwrap();
            std::fs::write(
                extensions.join("storage-scope.json"),
                serde_json::to_vec(&[scope]).unwrap(),
            )
            .unwrap();
        }
        let worker_paths = workers.each_ref().map(PathBuf::as_path);
        let catalogs = PublishedRoleCatalogs::from_directories(
            &coordinator,
            worker_paths,
            "fixture-role",
            ENDPOINT,
        )
        .unwrap();
        assert_eq!(
            catalogs.node_local_scope(ClusterRole::Coordinator).unwrap(),
            ("fixture-role", vec!["s3://bucket/metadata".to_owned()])
        );
        assert_eq!(
            catalogs.node_local_scope(ClusterRole::Worker).unwrap(),
            ("fixture-role", vec!["s3://bucket/data".to_owned()])
        );
        assert!(
            PublishedRoleCatalogs::from_directories(
                &coordinator,
                worker_paths,
                "incorrect-role",
                ENDPOINT
            )
            .is_err()
        );
        assert!(
            PublishedRoleCatalogs::from_directories(
                &coordinator,
                [&workers[0], &workers[0], &workers[2]],
                "fixture-role",
                ENDPOINT
            )
            .is_err()
        );
    }

    #[test]
    fn publication_binds_each_role_to_its_own_directory_and_scope() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().canonicalize().unwrap();
        let env_file = root.join("env.sh");
        std::fs::write(&env_file, "").unwrap();
        let coordinator = root.join("roles/coordinator");
        let backends = ["worker0", "worker1", "worker2"].map(|name| root.join("roles").join(name));
        for (role, directory) in std::iter::once(("coordinator", &coordinator))
            .chain(backends.iter().map(|path| ("worker", path)))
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
                "novarocks": {"role_etc_dirs": {"coordinator":coordinator,"worker0":backends[0],"worker1":backends[1],"worker2":backends[2]}},
                "object_store": {
                    "config": {"role_name": "fixture-role"},
                    "native_endpoint": "https://oss-cn-beijing-internal.aliyuncs.com"
                },
            })).unwrap(),
        ).unwrap();
        let backend_paths = backends.each_ref().map(PathBuf::as_path);
        let catalogs = PublishedRoleCatalogs::read(&env_file, &coordinator, backend_paths).unwrap();
        assert!(catalogs.is_node_local());
        let native = "https://oss-cn-beijing-internal.aliyuncs.com";
        assert!(catalogs.require_oss_storage(native).is_ok());
        assert!(
            catalogs
                .require_oss_storage("https://s3.oss-cn-beijing-internal.aliyuncs.com")
                .is_err()
        );
        for (role, prefix) in [
            (ClusterRole::Coordinator, "s3://bucket/coordinator"),
            (ClusterRole::Worker, "s3://bucket/worker"),
        ] {
            let (name, prefixes) = catalogs.node_local_scope(role).unwrap();
            assert_eq!(name, "fixture-role");
            assert_eq!(prefixes, [prefix]);
        }
        assert!(PublishedRoleCatalogs::read(&env_file, &backends[0], backend_paths).is_err());
        assert!(
            PublishedRoleCatalogs::read(
                &env_file,
                &coordinator,
                [&backends[0], &backends[0], &backends[2]]
            )
            .is_err()
        );
        let outside = root.join("outside");
        std::fs::create_dir(&outside).unwrap();
        assert!(PublishedRoleCatalogs::read(&env_file, &outside, backend_paths).is_err());
    }
}
