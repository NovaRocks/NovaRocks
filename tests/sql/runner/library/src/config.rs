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

use crate::suite_manifest::SuiteManifest;
use crate::types::*;
use anyhow::{Context, Result, bail};
use novarocks_cluster_harness::preconfigured_catalog::PublishedRoleCatalogs;
use novarocks_cluster_types::ClusterRole;
use regex::Regex;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

pub fn env_optional(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

pub fn detect_default_config(base_dir: &Path) -> Option<PathBuf> {
    let default_config = base_dir
        .join("tests")
        .join("sql")
        .join("runner")
        .join("conf")
        .join("default.toml");
    default_config.exists().then_some(default_config)
}

pub fn resolve_config_path(cli_path: Option<&str>, base_dir: &Path) -> Option<PathBuf> {
    if let Some(path) = resolve_path(cli_path, base_dir) {
        return Some(path);
    }
    if let Some(raw) = env_optional("NOVAROCKS_SQL_TEST_CONFIG") {
        return resolve_path(Some(&raw), base_dir).or_else(|| Some(PathBuf::from(raw)));
    }
    detect_default_config(base_dir)
}

pub fn load_runner_config(path: Option<&Path>) -> Result<RunnerConfig> {
    let Some(path) = path else {
        return Ok(RunnerConfig::default());
    };

    let content =
        fs::read_to_string(path).with_context(|| format!("read failed: {}", path.display()))?;
    let document: toml::Table = toml::from_str(&content)
        .with_context(|| format!("invalid TOML configuration: {}", path.display()))?;
    let mut config = RunnerConfig {
        path: Some(path.to_path_buf()),
        ..RunnerConfig::default()
    };

    if let Some(cluster) = document.get("cluster").and_then(toml::Value::as_table) {
        for (key, value) in cluster {
            anyhow::ensure!(
                ["host", "trino_port", "user"].contains(&key.as_str()),
                "unknown runner cluster key: {key}"
            );
            config
                .cluster
                .insert(key.clone(), toml_value_to_string(value));
        }
    }
    if let Some(environment) = document.get("env").and_then(toml::Value::as_table) {
        flatten_environment_values(environment, "env", &mut config.values);
    }
    if let Some(exclusive) = document.get("exclusive_fixture") {
        config.exclusive_fixture = exclusive
            .clone()
            .try_into()
            .context("[exclusive_fixture] requires string fixture settings")?;
    }
    if let Some(datasets) = document.get("prepared_datasets") {
        config.prepared_datasets = datasets
            .clone()
            .try_into()
            .context("[prepared_datasets] requires suite and scale input paths")?;
    }

    if let Some(references) = document.get("reference_inputs") {
        config.reference_inputs = references
            .clone()
            .try_into()
            .context("[reference_inputs] requires input receipt paths")?;
    }

    Ok(config)
}

impl RunnerConfig {
    fn fixture_input_path(&self, path: &Path) -> Result<PathBuf> {
        if path.is_absolute() {
            return Ok(path.to_path_buf());
        }
        let directory = self
            .path
            .as_deref()
            .and_then(Path::parent)
            .context("relative fixture input requires a runner configuration file")?;
        Ok(directory.join(path))
    }

    pub(crate) fn hive_reference_env(&self) -> Result<PathBuf> {
        let file = fixture_config_value(self, "spark_env_file")?
            .context("starting a Hive reference requires env.spark_env_file")?;
        let path = self.fixture_input_path(Path::new(&file))?;
        anyhow::ensure!(path.is_file(), "Hive reference environment is missing");
        Ok(path)
    }

    pub(crate) fn hms_prepared_input_path(&self) -> Result<PathBuf> {
        let path = fixture_config_value(self, "hms_prepared_input")?
            .context("missing env.hms_prepared_input")?;
        self.fixture_input_path(Path::new(&path))
    }

    pub(crate) fn prepared_dataset_path(&self, suite: &str, scale: &str) -> Result<PathBuf> {
        let path = self
            .prepared_datasets
            .get(suite)
            .and_then(|scales| scales.get(scale))
            .with_context(|| format!("missing prepared_datasets.{suite}.{scale}"))?;
        anyhow::ensure!(
            !path.as_os_str().is_empty(),
            "prepared_datasets.{suite}.{scale} is empty"
        );
        self.fixture_input_path(path)
    }
}

#[cfg(test)]
const FIXTURE_ENDPOINT_KEYS: [&str; 7] = [
    "iceberg_rest_uri",
    "iceberg_rest_warehouse",
    "iceberg_rest_mv_uri",
    "iceberg_rest_mv_warehouse",
    "oss_endpoint",
    "oss_ak",
    "oss_sk",
];
const FIXTURE_COMMON_KEYS: [&str; 5] = [
    "iceberg_rest_uri",
    "iceberg_rest_warehouse",
    "iceberg_rest_mv_uri",
    "iceberg_rest_mv_warehouse",
    "oss_endpoint",
];
const NATIVE_OSS_KEYS: [&str; 1] = ["oss_native_endpoint"];

pub(crate) fn project_fixture_value(config: &mut RunnerConfig, key: &str, value: &str) {
    for alias in [
        key.to_string(),
        format!("env.{key}"),
        format!("env.oss.{key}"),
    ] {
        config.values.insert(alias, value.to_string());
    }
}

fn fixture_config_value(config: &RunnerConfig, key: &str) -> Result<Option<String>> {
    let mut selected: Option<&String> = None;
    for alias in [
        key.to_string(),
        format!("env.{key}"),
        format!("env.oss.{key}"),
    ] {
        if let Some(value) = config.values.get(&alias) {
            anyhow::ensure!(
                !value.trim().is_empty(),
                "fixture runtime configuration required: {key} is empty; supply [env].{key}"
            );
            anyhow::ensure!(
                selected.is_none_or(|prior| prior == value),
                "fixture runtime configuration has conflicting aliases for {key}"
            );
            selected = Some(value);
        }
    }
    Ok(selected.cloned())
}

/// Temporary material cannot inhabit the node-local fixture branch.
enum FixtureObjectStore {
    Static {
        access_key: String,
        secret_key: String,
    },
    NodeLocal {
        native_endpoint: String,
    },
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum FixtureStorageKind {
    Minio,
    NodeLocal,
}

impl FixtureStorageKind {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Minio => "minio",
            Self::NodeLocal => "aliyun-oss",
        }
    }
}

/// Physical endpoints selected for one fixture batch.
/// Secrets deliberately have no Debug implementation.
pub(crate) struct FixtureEndpoints {
    values: [String; 5],
    object_store: FixtureObjectStore,
    region: String,
    path_style: String,
    metadata_name: String,
    data_name: String,
    generation: String,
    oss_role_directories: Option<OssRoleDirectories>,
    test_warehouse: Option<String>,
    helper_environment: BTreeMap<String, String>,
    stock_rest: Option<[String; 2]>,
}

struct OssRoleDirectories {
    role_name: String,
    coordinator: PathBuf,
    workers: [PathBuf; 3],
}

const FIXTURE_HELPER_KEYS: [(&str, &str); 6] = [
    (
        "spark_compose_project",
        "NOVA_FIXTURE_SPARK_COMPOSE_PROJECT",
    ),
    ("spark_compose_file", "NOVA_FIXTURE_SPARK_COMPOSE_FILE"),
    ("spark_compose_env", "NOVA_FIXTURE_SPARK_COMPOSE_ENV"),
    (
        "spark_compose_network",
        "NOVA_FIXTURE_SPARK_COMPOSE_NETWORK",
    ),
    ("spark_defaults", "NOVA_FIXTURE_SPARK_DEFAULTS"),
    ("spark_env_file", "NOVA_FIXTURE_SPARK_ENV_FILE"),
];

pub(crate) struct FixtureCatalogAccess {
    pub properties: BTreeMap<String, String>,
    pub extension: BTreeMap<String, String>,
    pub scope_files: BTreeMap<String, Vec<String>>,
    pub environment: novarocks_cluster_harness::CrossProcessChildEnvironment,
}

impl FixtureEndpoints {
    pub(crate) fn from_runner_config(config: &RunnerConfig) -> Result<Self> {
        Self::from_runner_config_with_environment(config, |key| env::var(key).ok())
    }

    fn from_runner_config_with_environment(
        config: &RunnerConfig,
        environment: impl Fn(&str) -> Option<String>,
    ) -> Result<Self> {
        let required = |key: &str| -> Result<String> {
            let value = fixture_config_value(config, key)?.with_context(|| {
                format!("fixture runtime configuration required: missing {key}; supply [env].{key}")
            })?;
            resolve_fixture_value(key, value, &environment)
        };
        let values = FIXTURE_COMMON_KEYS
            .map(required)
            .into_iter()
            .collect::<Result<Vec<_>>>()?;
        let node_local = Self::storage_kind(config)? == FixtureStorageKind::NodeLocal;
        let optional = |key: &str, default: &str| -> Result<String> {
            Ok(fixture_config_value(config, key)?.unwrap_or_else(|| default.into()))
        };
        let mode = optional("iceberg_object_store_credential_mode", "static")?;
        anyhow::ensure!(
            mode == if node_local { "node-local" } else { "static" },
            "fixture object-store kind and credential mode disagree"
        );
        let object_store = if node_local {
            for key in ["oss_ak", "oss_sk", "oss_token", "oss_session_token"] {
                anyhow::ensure!(
                    fixture_config_value(config, key)?.is_none(),
                    "node-local fixture configuration must omit {key}"
                );
            }
            FixtureObjectStore::NodeLocal {
                native_endpoint: required("oss_native_endpoint")?,
            }
        } else {
            FixtureObjectStore::Static {
                access_key: required("oss_ak")?,
                secret_key: required("oss_sk")?,
            }
        };
        let legacy_name = optional("iceberg_object_store_credential_name", "iceberg-test-data")?;
        let metadata_name = if node_local {
            required("iceberg_object_store_metadata_credential_name")?
        } else {
            optional(
                "iceberg_object_store_metadata_credential_name",
                &legacy_name,
            )?
        };
        let data_name = if node_local {
            required("iceberg_object_store_data_credential_name")?
        } else {
            optional("iceberg_object_store_data_credential_name", &legacy_name)?
        };
        let generation = if node_local {
            required("iceberg_object_store_credential_generation")?
        } else {
            optional("iceberg_object_store_credential_generation", "v1")?
        };
        let region = if node_local {
            required("oss_region")?
        } else {
            optional("oss_region", "us-east-1")?
        };
        let path_style = if node_local {
            required("oss_path_style")?
        } else {
            optional("oss_path_style", "true")?
        };
        anyhow::ensure!(
            matches!(path_style.as_str(), "true" | "false"),
            "oss_path_style must be true or false"
        );
        if let FixtureObjectStore::NodeLocal {
            native_endpoint, ..
        } = &object_store
        {
            anyhow::ensure!(
                !region.is_empty()
                    && region
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-'),
                "invalid OSS fixture region"
            );
            for name in [&metadata_name, &data_name] {
                novarocks_connector_types::NodeLocalCredentialReference::try_new(name, &generation)
                    .map_err(|_| anyhow::anyhow!("invalid OSS fixture source reference"))?;
            }
            anyhow::ensure!(
                path_style == "false"
                    && values[4] == format!("https://s3.oss-{region}-internal.aliyuncs.com"),
                "OSS fixture requires its exact regional internal S3 endpoint and virtual-host addressing"
            );
            anyhow::ensure!(
                native_endpoint == &format!("https://oss-{region}-internal.aliyuncs.com"),
                "OSS fixture role catalogs require their exact regional native endpoint"
            );
        }
        let oss_role_directories = if node_local {
            let path = |key: &str| config.fixture_input_path(Path::new(&required(key)?));
            Some(OssRoleDirectories {
                role_name: required("oss_role_name")?,
                coordinator: path("coordinator_etc_dir")?,
                workers: [
                    path("worker0_etc_dir")?,
                    path("worker1_etc_dir")?,
                    path("worker2_etc_dir")?,
                ],
            })
        } else {
            None
        };
        let helper_environment =
            fixture_helper_environment(config, |key| fixture_config_value(config, key))?;
        Ok(Self {
            values: values.try_into().expect("five endpoint keys"),
            object_store,
            region,
            path_style,
            metadata_name,
            data_name,
            generation,
            oss_role_directories,
            test_warehouse: fixture_config_value(config, "iceberg_test_warehouse")?,
            helper_environment,
            stock_rest: None,
        })
    }

    // An exclusive project has its own storage identity. Never complete a
    // partial section with endpoints or credentials from the shared project.
    pub(crate) fn exclusive_config(config: &RunnerConfig) -> RunnerConfig {
        RunnerConfig {
            path: config.path.clone(),
            values: config.exclusive_fixture.clone(),
            ..Default::default()
        }
    }

    pub(crate) fn missing_exclusive_keys(
        config: &RunnerConfig,
        storage: FixtureStorageKind,
        mv_hook: bool,
    ) -> Vec<String> {
        FIXTURE_COMMON_KEYS
            .into_iter()
            .chain(["iceberg_test_warehouse"])
            .chain(
                ["oss_ak", "oss_sk"]
                    .into_iter()
                    .filter(|_| storage == FixtureStorageKind::Minio),
            )
            .chain(mv_hook.then_some("publication_hook_control_uri"))
            .filter(|key| {
                config
                    .exclusive_fixture
                    .get(*key)
                    .is_none_or(|value| value.trim().is_empty())
            })
            .map(|key| format!("exclusive_fixture.{key}"))
            .collect()
    }

    pub(crate) fn from_exclusive_fixture(config: &RunnerConfig) -> Result<Self> {
        let exclusive = Self::exclusive_config(config);
        let missing = Self::missing_exclusive_keys(config, Self::storage_kind(&exclusive)?, false);
        anyhow::ensure!(missing.is_empty(), "missing {}", missing.join(", "));
        Ok(Self::from_runner_config(&exclusive)
            .context("invalid exclusive_fixture")?
            .with_primary_rest_mv())
    }

    pub(crate) fn exclusive_hook_control(config: &RunnerConfig) -> Result<String> {
        let key = "publication_hook_control_uri";
        let value = config
            .exclusive_fixture
            .get(key)
            .filter(|value| !value.trim().is_empty())
            .context("missing exclusive_fixture.publication_hook_control_uri")?;
        resolve_fixture_value(
            "exclusive_fixture.publication_hook_control_uri",
            value.clone(),
            &|key| env::var(key).ok(),
        )
    }

    pub(crate) fn minio_object_store(
        &self,
    ) -> Result<crate::fixture_object_store::FixtureObjectStore> {
        let FixtureObjectStore::Static {
            access_key,
            secret_key,
        } = &self.object_store
        else {
            bail!("prepared_dataset requires the shared MinIO fixture");
        };
        crate::fixture_object_store::FixtureObjectStore::new(
            self.values[4].clone(),
            access_key.clone(),
            secret_key.clone(),
        )
    }

    pub(crate) fn is_node_local(&self) -> bool {
        matches!(self.object_store, FixtureObjectStore::NodeLocal { .. })
    }

    pub(crate) fn role_local_catalog_access(&self) -> Result<FixtureCatalogAccess> {
        let mut access = FixtureCatalogAccess {
            properties: BTreeMap::from([
                ("s3.region".into(), self.region.clone()),
                ("s3.path-style-access".into(), self.path_style.clone()),
            ]),
            extension: BTreeMap::new(),
            scope_files: BTreeMap::new(),
            environment: Default::default(),
        };
        match &self.object_store {
            FixtureObjectStore::Static {
                access_key,
                secret_key,
            } => {
                access
                    .properties
                    .insert("s3.endpoint".into(), self.values[4].clone());
                for (property, key, material) in [
                    ("s3.aws-access-key", "AWS_S3_ACCESS_KEY_ID", access_key),
                    ("s3.aws-secret-key", "AWS_S3_SECRET_ACCESS_KEY", secret_key),
                ] {
                    access
                        .properties
                        .insert(property.into(), format!("${{ENV:{key}}}"));
                    access.environment.fe.insert(key.into(), material.clone());
                    access.environment.be.insert(key.into(), material.clone());
                }
            }
            FixtureObjectStore::NodeLocal { native_endpoint } => {
                let source = self
                    .oss_role_directories
                    .as_ref()
                    .context("missing OSS role directories")?;
                let published = PublishedRoleCatalogs::from_directories(
                    &source.coordinator,
                    source.workers.each_ref().map(PathBuf::as_path),
                    &source.role_name,
                    native_endpoint,
                )?;
                published.require_oss_storage(native_endpoint)?;
                access
                    .properties
                    .insert("s3.endpoint".into(), native_endpoint.clone());
                access
                    .extension
                    .insert("s3.storage-protocol".into(), "oss".into());
                access
                    .extension
                    .insert("s3.credential-source".into(), "aliyun-ecs-ram-role".into());
                access
                    .extension
                    .insert("s3.role-name".into(), "${ENV:NOVA_OSS_ROLE_NAME}".into());
                for (role, purpose, target) in [
                    (
                        ClusterRole::Coordinator,
                        "metadata",
                        &mut access.environment.fe,
                    ),
                    (ClusterRole::Worker, "data", &mut access.environment.be),
                ] {
                    let (role_name, prefixes) = published.node_local_scope(role)?;
                    target.insert("NOVA_OSS_ROLE_NAME".into(), role_name.into());
                    let filename = format!("ecs-{purpose}-scope.json");
                    access.extension.insert(
                        format!("s3.{purpose}.scope-prefixes-file"),
                        filename.clone(),
                    );
                    access.scope_files.insert(filename, prefixes);
                }
            }
        }
        Ok(access)
    }

    pub(crate) fn storage_kind(config: &RunnerConfig) -> Result<FixtureStorageKind> {
        match fixture_config_value(config, "fixture_object_store_kind")?.as_deref() {
            None | Some("minio") => Ok(FixtureStorageKind::Minio),
            Some("aliyun-oss") => Ok(FixtureStorageKind::NodeLocal),
            Some(kind) => bail!("unsupported fixture_object_store_kind {kind}"),
        }
    }

    pub(crate) fn check_source_storage(storage: FixtureStorageKind, source: &Path) -> Result<()> {
        if storage != FixtureStorageKind::NodeLocal {
            return Ok(());
        }
        static VENDED: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
            Regex::new(
                r#"(?i)["']credential\.(?:object-store-data|data-credential-vending)\.mode["']\s*=\s*["']vended["']"#,
            ).expect("vended-credential fixture pattern")
        });
        let text = fs::read_to_string(source)?;
        anyhow::ensure!(
            !VENDED.is_match(&text),
            "OSS node-local fixtures cannot run vended-credential scenario {}",
            source.display()
        );
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn reject_unsupported_sources(
        config: &RunnerConfig,
        sources: &BTreeMap<String, Vec<PathBuf>>,
    ) -> Result<()> {
        let storage = Self::storage_kind(config)?;
        for source in sources.values().flatten() {
            Self::check_source_storage(storage, source)?;
        }
        Ok(())
    }

    /// Keep the named ice_rest role on the same physical catalog as the
    /// isolated server hook and the fixture's default Spark catalog.
    pub(crate) fn with_primary_rest_mv(mut self) -> Self {
        if self.stock_rest.is_none() {
            self.stock_rest = Some([self.values[0].clone(), self.values[1].clone()]);
            self.values[0] = self.values[2].clone();
            self.values[1] = self.values[3].clone();
        }
        self
    }

    pub(crate) fn primary_rest_supports_mv(&self) -> bool {
        self.stock_rest.is_some()
    }

    /// Replaces every supported spelling, including aliases left by TOML flattening.
    pub(crate) fn project(&self, config: &mut RunnerConfig) -> BTreeMap<String, String> {
        if let Some(test) = &self.test_warehouse {
            project_fixture_value(config, "iceberg_test_warehouse", test);
        }
        for (key, value) in FIXTURE_COMMON_KEYS.iter().zip(&self.values) {
            project_fixture_value(config, key, value);
        }
        let kind = if self.is_node_local() {
            "aliyun-oss"
        } else {
            "minio"
        };
        let mode = if self.is_node_local() {
            "node-local"
        } else {
            "static"
        };
        for (key, value) in [
            ("fixture_object_store_kind", kind),
            ("iceberg_object_store_credential_mode", mode),
            ("oss_region", &self.region),
            ("oss_path_style", &self.path_style),
            (
                "iceberg_object_store_metadata_credential_name",
                &self.metadata_name,
            ),
            ("iceberg_object_store_data_credential_name", &self.data_name),
            (
                "iceberg_object_store_credential_generation",
                &self.generation,
            ),
        ] {
            project_fixture_value(config, key, value);
        }
        // Remove aliases projected by a previous batch using a different store.
        let obsolete: &[&str] =
            if let FixtureObjectStore::NodeLocal { native_endpoint } = &self.object_store {
                project_fixture_value(config, "oss_native_endpoint", native_endpoint);
                &["oss_ak", "oss_sk", "oss_token", "oss_session_token"]
            } else {
                &NATIVE_OSS_KEYS
            };
        for &key in obsolete {
            for alias in [
                key.to_owned(),
                format!("env.{key}"),
                format!("env.oss.{key}"),
            ] {
                config.values.remove(&alias);
            }
        }
        let [rest, warehouse, rest_mv, rest_mv_warehouse, endpoint] = &self.values;
        let (stock, stock_warehouse) = self
            .stock_rest
            .as_ref()
            .map_or((rest, warehouse), |[stock, stock_warehouse]| {
                (stock, stock_warehouse)
            });
        project_fixture_value(config, "iceberg_rest_stock_uri", stock);
        project_fixture_value(config, "iceberg_rest_stock_warehouse", stock_warehouse);
        let mut child: BTreeMap<String, String> = [
            ("AWS_S3_ENDPOINT", endpoint.clone()),
            ("AWS_S3_REGION", self.region.clone()),
            ("NOVAROCKS_ICEBERG_REST_URI", rest.clone()),
            ("NOVAROCKS_ICEBERG_REST_STOCK_URI", stock.clone()),
            (
                "NOVAROCKS_ICEBERG_REST_STOCK_WAREHOUSE",
                stock_warehouse.clone(),
            ),
            ("NOVAROCKS_ICEBERG_REST_WAREHOUSE", warehouse.clone()),
            ("NOVAROCKS_ICEBERG_REST_MV_URI", rest_mv.clone()),
            (
                "NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE",
                rest_mv_warehouse.clone(),
            ),
            ("NOVA_ENV_REST_WAREHOUSE_URI", warehouse.clone()),
        ]
        .into_iter()
        .map(|(key, value)| (key.into(), value))
        .collect();
        child.extend(self.helper_environment.clone());
        if let Some(test) = &self.test_warehouse {
            child.insert("NOVAROCKS_ICEBERG_TEST_WAREHOUSE".into(), test.clone());
        }
        if let FixtureObjectStore::Static {
            access_key,
            secret_key,
        } = &self.object_store
        {
            project_fixture_value(config, "oss_ak", access_key);
            project_fixture_value(config, "oss_sk", secret_key);
            for (key, value) in [
                ("AWS_S3_ACCESS_KEY_ID", access_key),
                ("AWS_S3_SECRET_ACCESS_KEY", secret_key),
                ("MINIO_ROOT_USER", access_key),
                ("MINIO_ROOT_PASSWORD", secret_key),
            ] {
                child.insert(key.into(), value.clone());
            }
        }
        child
    }
}

fn resolve_fixture_value(
    key: &str,
    value: String,
    environment: &impl Fn(&str) -> Option<String>,
) -> Result<String> {
    if let Some(reference) = value
        .strip_prefix("${ENV:")
        .and_then(|v| v.strip_suffix('}'))
    {
        anyhow::ensure!(
            !reference.is_empty()
                && reference
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
            "invalid fixture environment reference for {key}"
        );
        return environment(reference).filter(|v| !v.trim().is_empty())
            .with_context(|| format!("fixture runtime configuration requires environment variable {reference} declared by {key}"));
    }
    anyhow::ensure!(
        !value.contains("${ENV"),
        "fixture {key} must use a complete environment reference"
    );
    Ok(value)
}

fn fixture_helper_environment(
    config: &RunnerConfig,
    get: impl Fn(&str) -> Result<Option<String>>,
) -> Result<BTreeMap<String, String>> {
    let mut child = BTreeMap::new();
    for (key, environment) in FIXTURE_HELPER_KEYS {
        if let Some(value) = get(key)? {
            let value = match key {
                "spark_compose_file" | "spark_compose_env" | "spark_defaults"
                | "spark_env_file" => config
                    .fixture_input_path(Path::new(&value))?
                    .to_string_lossy()
                    .into_owned(),
                _ => value,
            };
            child.insert(environment.to_owned(), value);
        }
    }
    Ok(child)
}

fn toml_value_to_string(value: &toml::Value) -> String {
    value
        .as_str()
        .map(str::to_string)
        .unwrap_or_else(|| value.to_string())
}

fn flatten_environment_values(
    table: &toml::Table,
    scope: &str,
    values: &mut HashMap<String, String>,
) {
    for (key, value) in table {
        let scoped_key = format!("{scope}.{key}");
        if let Some(child) = value.as_table() {
            flatten_environment_values(child, &scoped_key, values);
            continue;
        }

        let value = toml_value_to_string(value);
        values.insert(scoped_key, value.clone());
        if scope == "env" {
            values.insert(key.clone(), value);
        } else if scope == "env.oss" {
            values.entry(key.clone()).or_insert(value);
        }
    }
}

pub(crate) fn insert_placeholder_default(
    variables: &mut HashMap<String, String>,
    key: &str,
    value: impl Into<String>,
) {
    let should_insert = variables
        .get(key)
        .map(|existing| existing.trim().is_empty())
        .unwrap_or(true);
    if should_insert {
        variables.insert(key.to_string(), value.into());
    }
}

pub(crate) fn apply_fixture_placeholder_defaults(variables: &mut HashMap<String, String>) {
    // These are the original local fixture constants. Cloud publications must
    // explicitly declare their source facts and never inherit local defaults.
    if variables
        .get("fixture_object_store_kind")
        .map(String::as_str)
        != Some("aliyun-oss")
    {
        let name = variables
            .get("iceberg_object_store_credential_name")
            .cloned()
            .unwrap_or_else(|| "iceberg-test-data".into());
        for (key, value) in [
            ("iceberg_object_store_credential_mode", "static"),
            (
                "iceberg_object_store_metadata_credential_name",
                name.as_str(),
            ),
            ("iceberg_object_store_data_credential_name", name.as_str()),
            ("oss_region", "us-east-1"),
            ("oss_path_style", "true"),
        ] {
            insert_placeholder_default(variables, key, value);
        }
    }
}

pub fn placeholder_variables(
    runner_config: &RunnerConfig,
    suite_name: &str,
) -> Result<HashMap<String, String>> {
    let mut variables = runner_config.values.clone();
    apply_fixture_placeholder_defaults(&mut variables);
    runner_config
        .fixture_names
        .as_ref()
        .context("SQL naming requires an admitted invocation")?
        .extend_suite_variables(suite_name, &mut variables)?;
    variables.insert("suite".to_string(), suite_name.to_string());
    // Mutable case artifacts sit under this invocation's warehouse.
    // Shared REST catalog defaults and prepared dataset warehouses use
    // their own author-provided addresses.
    if let Some(root) = variables.get("iceberg_test_warehouse")
        && root.starts_with("s3://")
    {
        variables.insert(
            "iceberg_test_warehouse".into(),
            format!(
                "{}/{}/artifacts/s{}",
                root.trim_end_matches('/'),
                variables["run_id"],
                variables["__suite_ordinal"]
            ),
        );
    }
    substitute_known_variable_values(&mut variables);
    Ok(variables)
}

fn substitute_known_variable_values(variables: &mut HashMap<String, String>) {
    let Ok(placeholder_re) = Regex::new(r"\$\{([A-Za-z0-9_.-]+)\}") else {
        return;
    };
    let snapshot = variables.clone();
    for (current_key, value) in variables.iter_mut() {
        if !value.contains("${") {
            continue;
        }
        let mut substituted = String::with_capacity(value.len());
        let mut last = 0usize;
        for captures in placeholder_re.captures_iter(value) {
            let matched = captures.get(0).expect("placeholder match");
            let key = captures.get(1).expect("placeholder key").as_str();
            substituted.push_str(&value[last..matched.start()]);
            if key == current_key {
                substituted.push_str(matched.as_str());
            } else if let Some(replacement) = snapshot.get(key) {
                substituted.push_str(replacement);
            } else {
                substituted.push_str(matched.as_str());
            }
            last = matched.end();
        }
        substituted.push_str(&value[last..]);
        *value = substituted;
    }
}

pub fn case_auto_db_name(run: &str, ordinal: usize) -> Result<String> {
    crate::fixture_context::resource(run, 'd', ordinal, 0)
}

pub fn case_placeholder_variables(
    base_variables: &HashMap<String, String>,
    case_id: &str,
) -> Result<HashMap<String, String>> {
    let mut variables = base_variables.clone();
    let run = base_variables
        .get("suite_run_id")
        .context("SQL case omitted admitted run identity")?;
    let index = base_variables
        .get(&format!("__case_ordinal.{case_id}"))
        .context("SQL case omitted its frozen ordinal")?
        .parse::<usize>()?;
    variables.insert("case_id".into(), case_id.to_string());
    variables.insert("run_id".into(), run.clone());
    for slot in 0..10 {
        variables.insert(
            format!("uuid{slot}"),
            crate::fixture_context::resource(run, 'u', index, slot)?,
        );
    }
    variables.insert("case_db".into(), case_auto_db_name(run, index)?);
    for slot in 1..9 {
        variables.insert(
            format!("case_db_{}", slot + 1),
            crate::fixture_context::resource(run, 'd', index, slot)?,
        );
    }
    Ok(variables)
}

pub fn substitute_placeholders(
    raw: &str,
    variables: &HashMap<String, String>,
    context: &str,
) -> Result<String> {
    let placeholder_re =
        Regex::new(r"\$\{([A-Za-z0-9_.-]+)\}").context("failed to compile placeholder regex")?;
    let mut substituted = String::with_capacity(raw.len());
    let mut last = 0usize;
    for captures in placeholder_re.captures_iter(raw) {
        let matched = captures.get(0).expect("placeholder match");
        let key = captures.get(1).expect("placeholder key").as_str();
        substituted.push_str(&raw[last..matched.start()]);
        let Some(value) = variables.get(key) else {
            bail!("{}: missing placeholder variable '{}'", context, key);
        };
        substituted.push_str(value);
        last = matched.end();
    }
    substituted.push_str(&raw[last..]);
    Ok(substituted)
}

pub fn resolve_target_port(cli_port: Option<&str>, runner_config: &RunnerConfig) -> Result<String> {
    if let Some(port) = cli_port.filter(|v| !v.trim().is_empty()) {
        return Ok(port.trim().to_string());
    }
    if let Some(port) = env_optional("NOVAROCKS_SQL_TEST_TRINO_PORT") {
        return Ok(port);
    }
    if let Some(port) = runner_config
        .cluster
        .get("trino_port")
        .filter(|v| !v.trim().is_empty())
    {
        return Ok(port.trim().to_string());
    }
    bail!(
        "target port is not set; provide --trino-port or NOVAROCKS_SQL_TEST_TRINO_PORT, or configure tests/sql/runner/conf/default.toml with [cluster].trino_port"
    );
}

pub fn resolve_repo_root() -> Result<PathBuf> {
    let mut dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    loop {
        if dir.join("tests/sql/correctness").is_dir() && dir.join("Cargo.toml").is_file() {
            return Ok(dir);
        }
        if !dir.pop() {
            break;
        }
    }
    bail!(
        "failed to resolve repo root from manifest directory {}",
        env!("CARGO_MANIFEST_DIR")
    )
}

pub fn resolve_path(path_value: Option<&str>, base_dir: &Path) -> Option<PathBuf> {
    let raw = path_value?;
    let path = PathBuf::from(raw);
    if path.is_absolute() {
        Some(path)
    } else {
        Some(base_dir.join(path))
    }
}

pub fn parse_bool(raw: &str) -> Result<bool> {
    let lowered = raw.trim().to_lowercase();
    match lowered.as_str() {
        "1" | "true" | "yes" | "y" | "on" => Ok(true),
        "0" | "false" | "no" | "n" | "off" => Ok(false),
        _ => bail!("invalid boolean value: {}", raw),
    }
}

pub fn build_suite_configs(base_dir: &Path) -> Result<BTreeMap<String, SuiteConfig>> {
    let suites_dir = base_dir.join("tests/sql/correctness");
    let entries = fs::read_dir(&suites_dir)
        .with_context(|| format!("failed to read {}", suites_dir.display()))?;

    let mut suite_configs: BTreeMap<String, SuiteConfig> = BTreeMap::new();
    for entry in entries {
        let entry = entry?;
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }

        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with('_') || name == "rust" {
            continue;
        }

        let sql_dir = path.join("sql");
        if !sql_dir.exists() || !sql_dir.is_dir() {
            continue;
        }

        let config = SuiteConfig {
            name: name.clone(),
            sql_dir,
            result_dir: Some(path.join("result")),
            sql_glob: "*.sql".into(),
            default_catalog: "default_catalog".into(),
            auto_case_db: false,
            verify_default: true,
            init_sql: path
                .join("init.sql")
                .exists()
                .then(|| path.join("init.sql")),
            cleanup_sql: path
                .join("cleanup.sql")
                .exists()
                .then(|| path.join("cleanup.sql")),
            manifest: SuiteManifest::load(&path.join("suite.toml"))?,
        };
        suite_configs.insert(name, config);
    }

    Ok(suite_configs)
}

pub fn wildcard_match(name: &str, pattern: &str) -> bool {
    if pattern == "*.sql" {
        return name.ends_with(".sql");
    }
    if pattern == "q*.sql" {
        return name.starts_with('q') && name.ends_with(".sql");
    }

    let escaped = regex::escape(pattern)
        .replace("\\*", ".*")
        .replace("\\?", ".");
    let expr = format!("^{}$", escaped);
    Regex::new(&expr)
        .map(|re| re.is_match(name))
        .unwrap_or(false)
}

pub fn list_sql_files(sql_dir: &Path, pattern: &str) -> Result<Vec<PathBuf>> {
    let mut files: Vec<PathBuf> = Vec::new();
    for entry in
        fs::read_dir(sql_dir).with_context(|| format!("read dir failed: {}", sql_dir.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
            continue;
        };
        if wildcard_match(name, pattern) {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn suite_discovery_uses_only_the_correctness_root() {
        let temp = tempdir().expect("temporary repository root");
        let correctness_sql = temp.path().join("tests/sql/correctness/filter/sql");
        let benchmark_sql = temp.path().join("tests/sql/benchmarks/ssb/sql");
        fs::create_dir_all(&correctness_sql).expect("create correctness suite");
        fs::create_dir_all(&benchmark_sql).expect("create benchmark workload");

        let correctness = build_suite_configs(temp.path()).expect("discover correctness suites");

        assert_eq!(correctness.keys().collect::<Vec<_>>(), vec!["filter"]);
    }

    #[test]
    fn suite_discovery_fails_when_the_correctness_root_is_absent() {
        let temp = tempdir().expect("temporary repository root");

        let error = build_suite_configs(temp.path())
            .expect_err("missing correctness root must not fall back");

        assert!(format!("{error:#}").contains("tests/sql/correctness"));
    }

    #[test]
    fn loads_toml_config_and_flattens_nested_environment_values() {
        let directory = tempdir().expect("temporary config directory");
        let path = directory.path().join("runner.toml");
        fs::write(
            &path,
            r#"
[cluster]
host = "127.0.0.1"
trino_port = "9030"

[env]
hms_prepared_input = "inputs/hms.json"

[env.oss]
oss_endpoint = "http://127.0.0.1:9000"

[reference_inputs]
trino_jdbc_driver = "inputs/trino-jdbc.json"
trino_helm_directories = "inputs/trino-helm.json"
"#,
        )
        .expect("write runner configuration");

        let config = load_runner_config(Some(&path)).expect("load TOML configuration");

        assert_eq!(
            config.hms_prepared_input_path().unwrap(),
            directory.path().join("inputs/hms.json")
        );
        assert_eq!(
            config.reference_inputs.trino_jdbc_driver.as_deref(),
            Some(Path::new("inputs/trino-jdbc.json"))
        );
        assert_eq!(
            config.reference_inputs.trino_helm_directories.as_deref(),
            Some(Path::new("inputs/trino-helm.json"))
        );
        assert!(config.reference_inputs.trino_python_client.is_none());
        assert_eq!(config.cluster.get("host"), Some(&"127.0.0.1".to_string()));
        assert_eq!(
            config.values.get("oss_endpoint"),
            Some(&"http://127.0.0.1:9000".to_string())
        );
        assert_eq!(
            config.values.get("env.oss.oss_endpoint"),
            Some(&"http://127.0.0.1:9000".to_string())
        );
    }

    #[test]
    fn shipped_toml_configurations_load_from_the_runner_directory() {
        let repo_root = resolve_repo_root().expect("repo root");
        for name in ["default.toml", "iceberg.toml", "iceberg-local.toml"] {
            let path = repo_root.join("tests/sql/runner/conf").join(name);
            let config = load_runner_config(Some(&path)).expect("load shipped TOML configuration");
            assert!(config.cluster.contains_key("host"), "{name}");
            assert!(config.cluster.contains_key("trino_port"), "{name}");
        }
    }

    #[test]
    fn placeholder_variables_substitute_fixture_values_after_run_ids_exist() {
        let mut runner_config = RunnerConfig::default();
        runner_config.values.insert(
            "iceberg_test_warehouse".to_string(),
            "/tmp/novarocks-sql-test/${suite_uuid0}/${run_id}/".to_string(),
        );

        runner_config.fixture_names = Some(std::sync::Arc::new(
            crate::fixture_context::test_names("iceberg", &["case"]),
        ));
        let variables = placeholder_variables(&runner_config, "iceberg").unwrap();
        let warehouse = variables.get("iceberg_test_warehouse").expect("warehouse");
        let suite_uuid0 = variables.get("suite_uuid0").expect("suite uuid");
        let run_id = variables.get("run_id").expect("run id");

        assert_eq!(
            warehouse,
            &format!("/tmp/novarocks-sql-test/{suite_uuid0}/{run_id}/")
        );
        assert!(!warehouse.contains("${"));
    }

    #[test]
    fn mutable_extra_warehouse_uses_run_scope_without_rebinding_ready_datasets() {
        let mut config = RunnerConfig {
            fixture_names: Some(std::sync::Arc::new(crate::fixture_context::test_names(
                "iceberg",
                &["case"],
            ))),
            ..RunnerConfig::default()
        };
        for (key, value) in [
            ("iceberg_test_warehouse", "s3://novarocks/legacy-extra"),
            (
                "dataset_iceberg_catalog_warehouse",
                "s3://novarocks/benchmark/ready",
            ),
            (
                "iceberg_rest_warehouse",
                "s3://novarocks/readonly-server-root",
            ),
        ] {
            config.values.insert(key.into(), value.into());
        }
        let values = placeholder_variables(&config, "iceberg").unwrap();
        assert_eq!(
            values["iceberg_test_warehouse"],
            format!(
                "s3://novarocks/legacy-extra/{}/artifacts/s0",
                values["run_id"]
            )
        );
        assert_eq!(
            values["dataset_iceberg_catalog_warehouse"],
            "s3://novarocks/benchmark/ready"
        );
        assert_eq!(
            values["iceberg_rest_warehouse"],
            "s3://novarocks/readonly-server-root"
        );
        assert_eq!(
            config.values["iceberg_test_warehouse"],
            "s3://novarocks/legacy-extra"
        );
        config
            .values
            .insert("iceberg_test_warehouse".into(), "/tmp/private-extra".into());
        assert_eq!(
            placeholder_variables(&config, "iceberg").unwrap()["iceberg_test_warehouse"],
            "/tmp/private-extra"
        );
    }
    #[test]
    fn fixture_defaults_never_invent_endpoints_or_credentials() {
        let mut variables = HashMap::new();
        apply_fixture_placeholder_defaults(&mut variables);
        for key in FIXTURE_ENDPOINT_KEYS.into_iter().chain(NATIVE_OSS_KEYS) {
            assert!(!variables.contains_key(key), "invented {key}");
        }
    }

    fn configured_fixture() -> (tempfile::TempDir, PathBuf) {
        let directory = tempdir().unwrap();
        let env_file = directory.path().join("env.sh");
        fs::write(&env_file, "export NOVA_ENV_READY=true\n").unwrap();
        let path = directory.path().join("sql-test.toml");
        fs::write(
            &path,
            format!(
                r#"
[cluster]
host = "127.0.0.1"
trino_port = "23223"

[env]
fixture_env_file = {env_file:?}
iceberg_test_warehouse = "s3://novarocks/worktree/test"
iceberg_rest_uri = "http://127.0.0.1:38181"
iceberg_rest_warehouse = "s3://warehouse/worktree/rest"
iceberg_rest_mv_uri = "http://127.0.0.1:38182"
iceberg_rest_mv_warehouse = "s3://warehouse/worktree/rest-mv"
oss_endpoint = "http://127.0.0.1:38000"
oss_ak = "fixture-key"
oss_sk = "fixture-secret"
"#
            ),
        )
        .unwrap();
        (directory, path)
    }

    #[test]
    fn exclusive_projection_keeps_stock_and_hook_endpoints_separate_from_shared_oss() {
        let (_directory, mut config) = node_local_config();
        config.exclusive_fixture.extend(
            [
                ("iceberg_rest_uri", "http://127.0.0.1:29002"),
                ("iceberg_rest_warehouse", "s3://warehouse/exclusive/stock"),
                ("iceberg_rest_mv_uri", "http://127.0.0.1:29003"),
                ("iceberg_rest_mv_warehouse", "s3://warehouse/exclusive/mv"),
                ("iceberg_test_warehouse", "s3://warehouse/exclusive/test"),
                ("oss_endpoint", "http://127.0.0.1:29000"),
                ("oss_ak", "fixture-key"),
                ("oss_sk", "fixture-secret"),
                ("publication_hook_control_uri", "http://127.0.0.1:29005"),
            ]
            .map(|(key, value)| (key.to_owned(), value.to_owned())),
        );
        let projection = FixtureEndpoints::from_exclusive_fixture(&config).unwrap();
        let access = projection.role_local_catalog_access().unwrap();
        let child = projection.project(&mut config);
        assert!(
            fixture_config_value(&config, "oss_native_endpoint")
                .unwrap()
                .is_none()
        );
        assert_eq!(access.properties["s3.endpoint"], "http://127.0.0.1:29000");
        assert!(access.extension.is_empty());
        assert_eq!(
            config.values["iceberg_test_warehouse"],
            "s3://warehouse/exclusive/test"
        );
        assert_eq!(
            config.values["iceberg_rest_stock_uri"],
            "http://127.0.0.1:29002"
        );
        assert_eq!(
            child["NOVAROCKS_ICEBERG_REST_URI"],
            "http://127.0.0.1:29003"
        );
        assert_eq!(
            child["NOVAROCKS_ICEBERG_REST_STOCK_URI"],
            "http://127.0.0.1:29002"
        );
        assert_eq!(child["AWS_S3_ACCESS_KEY_ID"], "fixture-key");
        assert_eq!(
            FixtureEndpoints::exclusive_hook_control(&config).unwrap(),
            "http://127.0.0.1:29005"
        );
    }

    #[test]
    fn prepared_input_paths_and_environment_names_have_distinct_owners() {
        let (directory, path) = configured_fixture();
        fs::write(
            &path,
            r#"
[env]
oss_endpoint = "shared"
[env.first]
oss_endpoint = "other"
[env.second]
oss_endpoint = "also-other"
[exclusive_fixture]
oss_endpoint = "exclusive"
[prepared_datasets.tpc-h]
"1" = "tpch-ready.json"
"10" = "tpch-other.json"
"#,
        )
        .unwrap();
        let config = load_runner_config(Some(&path)).unwrap();
        assert_eq!(
            fixture_config_value(&config, "oss_endpoint")
                .unwrap()
                .as_deref(),
            Some("shared")
        );
        assert_eq!(config.values["env.first.oss_endpoint"], "other");
        assert_eq!(config.values["env.second.oss_endpoint"], "also-other");
        assert_eq!(config.exclusive_fixture["oss_endpoint"], "exclusive");
        assert_eq!(
            config.prepared_dataset_path("tpc-h", "1").unwrap(),
            directory.path().join("tpch-ready.json")
        );
        assert!(config.prepared_dataset_path("tpc-h", "100").is_err());
    }

    #[test]
    fn loaded_fixture_requires_complete_unambiguous_runtime_configuration() {
        let (_directory, path) = configured_fixture();
        let configured = load_runner_config(Some(&path)).unwrap();
        for key in FIXTURE_ENDPOINT_KEYS {
            let mut missing = configured.clone();
            for alias in [
                key.to_string(),
                format!("env.{key}"),
                format!("env.oss.{key}"),
            ] {
                missing.values.remove(&alias);
            }
            let error = FixtureEndpoints::from_runner_config(&missing)
                .err()
                .expect("missing input must fail");
            assert!(error.to_string().contains(key), "{error}");
            assert!(error.to_string().contains("[env]"), "{error}");
        }
        let mut conflict = configured.clone();
        conflict
            .values
            .insert("env.oss.oss_endpoint".into(), "foreign".into());
        assert!(
            FixtureEndpoints::from_runner_config(&conflict)
                .err()
                .unwrap()
                .to_string()
                .contains("conflicting aliases")
        );
        let mut blank = configured.clone();
        blank.values.insert("oss_ak".into(), String::new());
        assert!(FixtureEndpoints::from_runner_config(&blank).is_err());
        let mut projected = configured.clone();
        FixtureEndpoints::from_runner_config(&configured)
            .unwrap()
            .project(&mut projected);
        assert!(FixtureEndpoints::from_runner_config(&projected).is_ok());
    }

    #[test]
    fn shipped_configs_cannot_resolve_a_fixture_without_runtime_configuration() {
        let repo_root = resolve_repo_root().unwrap();
        for name in ["default.toml", "iceberg.toml", "iceberg-local.toml"] {
            let config =
                load_runner_config(Some(&repo_root.join("tests/sql/runner/conf").join(name)))
                    .unwrap();
            let error = FixtureEndpoints::from_runner_config(&config)
                .err()
                .expect("no endpoint fallback");
            assert!(
                error
                    .to_string()
                    .contains("fixture runtime configuration required")
            );
        }
    }

    // Retained while Paimon-specific tests are suspended.
    #[cfg(any())]
    #[test]
    fn paimon_keys_append_to_the_generated_final_env_table() {
        let (_directory, path) = configured_fixture();
        let mut source = fs::read_to_string(&path)
            .unwrap()
            .replace("fixture-key", "${ENV:AWS_S3_ACCESS_KEY_ID}")
            .replace("fixture-secret", "${ENV:AWS_S3_SECRET_ACCESS_KEY}");
        // These are the fields appended by docker/paimon-read/fixture.py.
        source.push_str(
            r#"
paimon_fixture_manifest = "/tmp/paimon/manifest.json"
paimon_warehouse = "s3://warehouse/private/paimon"
paimon_catalog_sql = "/tmp/paimon/catalog.sql"
paimon_object_store_credential_name = "iceberg-test-data"
paimon_object_store_credential_generation = "v1"
"#,
        );
        fs::write(&path, source).unwrap();
        let mut config = load_runner_config(Some(&path)).unwrap();
        let physical =
            FixtureEndpoints::from_runner_config_with_environment(&config, |key| match key {
                "AWS_S3_ACCESS_KEY_ID" => Some("paimon-key".into()),
                "AWS_S3_SECRET_ACCESS_KEY" => Some("paimon-secret".into()),
                _ => panic!("literal configuration unexpectedly read {key}"),
            })
            .unwrap();
        let child = physical.project(&mut config);
        assert_eq!(
            config.values["paimon_warehouse"],
            "s3://warehouse/private/paimon"
        );
        assert_eq!(
            config.values["env.paimon_object_store_credential_name"],
            "iceberg-test-data"
        );
        assert_eq!(config.values["env.oss.oss_ak"], "paimon-key");
        assert_eq!(config.values["env.oss_sk"], "paimon-secret");
        assert_eq!(child["AWS_S3_ACCESS_KEY_ID"], "paimon-key");
        assert_eq!(child["AWS_S3_SECRET_ACCESS_KEY"], "paimon-secret");
    }

    #[test]
    fn explicit_environment_references_reject_missing_empty_or_malformed_inputs() {
        let (_directory, path) = configured_fixture();
        let mut config = load_runner_config(Some(&path)).unwrap();
        FixtureEndpoints::from_runner_config_with_environment(&config, |_| {
            panic!("literal value must not read process environment")
        })
        .unwrap();
        project_fixture_value(&mut config, "oss_sk", "${ENV:FIXTURE_SECRET}");
        for value in [None, Some(String::new()), Some("  ".into())] {
            let error =
                FixtureEndpoints::from_runner_config_with_environment(&config, |_| value.clone())
                    .err()
                    .expect("missing referenced credential must fail");
            assert!(error.to_string().contains("FIXTURE_SECRET"));
        }
        for malformed in [
            "${ENV}",
            "${ENV:}",
            "${ENV:BAD-NAME}",
            "${ENV:SECRET",
            "prefix${ENV:SECRET}",
            "${ENV:SECRET}suffix",
        ] {
            project_fixture_value(&mut config, "oss_sk", malformed);
            assert!(
                FixtureEndpoints::from_runner_config_with_environment(&config, |_| panic!(
                    "malformed reference must not be read"
                ))
                .is_err()
            );
        }
    }
    fn node_local_config() -> (tempfile::TempDir, RunnerConfig) {
        let (directory, path) = configured_fixture();
        let mut config = load_runner_config(Some(&path)).unwrap();
        for key in ["oss_ak", "oss_sk"] {
            for alias in [
                key.to_string(),
                format!("env.{key}"),
                format!("env.oss.{key}"),
            ] {
                config.values.remove(&alias);
            }
        }
        for (key, value) in [
            ("fixture_object_store_kind", "aliyun-oss"),
            (
                "oss_endpoint",
                "https://s3.oss-cn-beijing-internal.aliyuncs.com",
            ),
            (
                "oss_native_endpoint",
                "https://oss-cn-beijing-internal.aliyuncs.com",
            ),
            ("oss_region", "cn-beijing"),
            ("oss_path_style", "false"),
            ("iceberg_object_store_credential_mode", "node-local"),
            (
                "iceberg_object_store_metadata_credential_name",
                "iceberg-oss-metadata",
            ),
            (
                "iceberg_object_store_data_credential_name",
                "iceberg-oss-data",
            ),
            ("iceberg_object_store_credential_generation", "v1-fixture"),
            ("oss_role_name", "novarocks-ecs"),
            ("coordinator_etc_dir", "/tmp/fixture/coordinator"),
            ("worker0_etc_dir", "/tmp/fixture/worker0"),
            ("worker1_etc_dir", "/tmp/fixture/worker1"),
            ("worker2_etc_dir", "/tmp/fixture/worker2"),
        ] {
            project_fixture_value(&mut config, key, value);
        }
        (directory, config)
    }

    #[test]
    fn exclusive_oss_preserves_node_local_authority_without_borrowing_shared_values() {
        let (_directory, cloud) = node_local_config();
        let mut config = RunnerConfig {
            path: cloud.path.clone(),
            exclusive_fixture: cloud
                .values
                .into_iter()
                .filter(|(key, _)| !key.contains('.'))
                .collect(),
            ..Default::default()
        };
        config.exclusive_fixture.extend(
            [
                ("iceberg_rest_uri", "http://127.0.0.1:29002"),
                ("iceberg_rest_mv_uri", "http://127.0.0.1:29003"),
                ("iceberg_test_warehouse", "s3://fixture/exclusive/test"),
            ]
            .map(|(key, value)| (key.to_owned(), value.to_owned())),
        );
        let projection = FixtureEndpoints::from_exclusive_fixture(&config).unwrap();
        assert!(projection.is_node_local());
        project_fixture_value(&mut config, "oss_ak", "previous-batch");
        let child = projection.project(&mut config);
        assert!(fixture_config_value(&config, "oss_ak").unwrap().is_none());
        assert_eq!(
            child["NOVAROCKS_ICEBERG_REST_URI"],
            "http://127.0.0.1:29003"
        );
        assert_eq!(
            child["NOVAROCKS_ICEBERG_REST_STOCK_URI"],
            "http://127.0.0.1:29002"
        );
        assert!(!child.contains_key("AWS_S3_SECRET_ACCESS_KEY"));
        config
            .exclusive_fixture
            .insert("oss_ak".into(), "unexpected".into());
        assert!(FixtureEndpoints::from_exclusive_fixture(&config).is_err());
        config.exclusive_fixture.remove("oss_ak");
        config.exclusive_fixture.remove("oss_native_endpoint");
        assert!(FixtureEndpoints::from_exclusive_fixture(&config).is_err());
    }

    #[test]
    fn node_local_fixture_projection_has_no_material_or_ambient_lookup() {
        let (_directory, mut config) = node_local_config();
        let endpoints = FixtureEndpoints::from_runner_config_with_environment(&config, |_| {
            panic!("node-local fixture must not read ambient material")
        })
        .unwrap();
        assert!(endpoints.is_node_local());
        let child = endpoints.project(&mut config);
        assert_eq!(
            config.values["iceberg_object_store_credential_mode"],
            "node-local"
        );
        assert_eq!(
            config.values["iceberg_object_store_metadata_credential_name"],
            "iceberg-oss-metadata"
        );
        assert_eq!(
            config.values["iceberg_object_store_data_credential_name"],
            "iceberg-oss-data"
        );
        assert_eq!(config.values["oss_region"], "cn-beijing");
        assert_eq!(config.values["oss_path_style"], "false");
        assert_eq!(
            config.values["oss_native_endpoint"],
            "https://oss-cn-beijing-internal.aliyuncs.com"
        );
        assert_eq!(
            child["AWS_S3_ENDPOINT"],
            "https://s3.oss-cn-beijing-internal.aliyuncs.com"
        );
        for key in [
            "AWS_S3_ACCESS_KEY_ID",
            "AWS_S3_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "MINIO_ROOT_USER",
            "MINIO_ROOT_PASSWORD",
        ] {
            assert!(!child.contains_key(key));
        }
        for key in ["oss_ak", "oss_sk"] {
            assert!(fixture_config_value(&config, key).unwrap().is_none());
        }
        assert!(FixtureEndpoints::from_runner_config(&config).is_ok());
    }

    #[test]
    fn node_local_fixture_refuses_incomplete_mixed_or_wrong_route_inputs() {
        let (_directory, config) = node_local_config();
        for (key, value) in [
            ("oss_ak", "snapshot"),
            ("oss_sk", "snapshot"),
            ("oss_session_token", "snapshot"),
            ("oss_region", "other/region"),
            ("oss_endpoint", "http://minio:9000"),
            (
                "oss_native_endpoint",
                "https://s3.oss-cn-beijing-internal.aliyuncs.com",
            ),
            ("oss_path_style", "true"),
            ("iceberg_object_store_credential_mode", "static"),
            ("iceberg_object_store_data_credential_name", "invalid/name"),
        ] {
            let mut changed = config.clone();
            project_fixture_value(&mut changed, key, value);
            assert!(
                FixtureEndpoints::from_runner_config(&changed).is_err(),
                "{key}"
            );
        }
        for key in [
            "oss_region",
            "oss_path_style",
            "oss_native_endpoint",
            "iceberg_object_store_metadata_credential_name",
            "iceberg_object_store_data_credential_name",
            "iceberg_object_store_credential_generation",
        ] {
            let mut changed = config.clone();
            for alias in [
                key.to_string(),
                format!("env.{key}"),
                format!("env.oss.{key}"),
            ] {
                changed.values.remove(&alias);
            }
            assert!(
                FixtureEndpoints::from_runner_config(&changed).is_err(),
                "{key}"
            );
        }
    }

    #[test]
    fn cloud_fixture_rejects_vended_scenarios_before_launch() {
        let (directory, config) = node_local_config();
        let (_local_directory, local_path) = configured_fixture();
        let local_config = load_runner_config(Some(&local_path)).unwrap();
        for invalid in ["", "unknown"] {
            let mut changed = local_config.clone();
            project_fixture_value(&mut changed, "fixture_object_store_kind", invalid);
            assert!(FixtureEndpoints::storage_kind(&changed).is_err());
        }
        let mut mixed = config.clone();
        mixed
            .values
            .insert("env.oss.fixture_object_store_kind".into(), "minio".into());
        assert!(FixtureEndpoints::storage_kind(&mixed).is_err());
        let source = directory.path().join("vended.sql");
        fs::write(&source, r#"CREATE EXTERNAL CATALOG c PROPERTIES ("credential.object-store-data.mode" = "vended");"#).unwrap();
        assert!(
            FixtureEndpoints::reject_unsupported_sources(
                &config,
                &BTreeMap::from([("custom".into(), vec![source])])
            )
            .is_err()
        );
    }
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CorpusSession {
    pub time_zone: String,
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CorpusDeclaration {
    session: CorpusSession,
}
pub(crate) fn load_corpus_session(root: &Path) -> Result<CorpusSession> {
    let path = root.join("tests/sql/correctness/corpus.toml");
    let content = fs::read_to_string(&path)
        .with_context(|| format!("read corpus session declaration: {}", path.display()))?;
    let declaration: CorpusDeclaration =
        toml::from_str(&content).context("invalid corpus session declaration")?;
    anyhow::ensure!(
        !declaration.session.time_zone.trim().is_empty(),
        "corpus time zone must be explicit"
    );
    Ok(declaration.session)
}

#[cfg(test)]
mod trino_config_tests {
    use super::*;
    #[test]
    fn removed_mysql_cluster_keys_fail_during_configuration_parsing() {
        let root = tempfile::TempDir::new().unwrap();
        let path = root.path().join("runner.toml");
        for key in ["port", "password", "http_port"] {
            fs::write(&path, format!("[cluster]\n{key} = '9030'\n")).unwrap();
            assert!(
                load_runner_config(Some(&path))
                    .unwrap_err()
                    .to_string()
                    .contains("unknown runner cluster key")
            );
        }
    }
    #[test]
    fn corpus_session_requires_explicit_known_declaration() {
        let root = tempfile::TempDir::new().unwrap();
        assert!(load_corpus_session(root.path()).is_err());
        let dir = root.path().join("tests/sql/correctness");
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("corpus.toml");
        for declaration in [
            "[session]\n",
            "[session]\ntime_zone = ''\n",
            "[session]\ntime_zone = 'Asia/Shanghai'\nextra = true\n",
        ] {
            fs::write(&path, declaration).unwrap();
            assert!(load_corpus_session(root.path()).is_err());
        }
        fs::write(&path, "[session]\ntime_zone = 'Asia/Shanghai'\n").unwrap();
        assert_eq!(
            load_corpus_session(root.path()).unwrap().time_zone,
            "Asia/Shanghai"
        );
    }
}
