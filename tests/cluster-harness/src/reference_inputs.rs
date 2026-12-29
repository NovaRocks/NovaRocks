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

//! Bind declared image references and explicitly supplied local input receipts.
// Design: ADR-0231 (docs/adr/ADR-0231-reference-inputs-declared-once-and-bound-per-run.md)
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReferenceInput {
    TrinoImage,
    GatewayImages,
    TrinoJdbcDriver,
    TrinoHelmDirectories,
    TrinoPythonClient,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrinoImageRef {
    pub alias: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_id: Option<String>,
    pub version: String,
}

impl TrinoImageRef {
    /// System consumers launch the immutable identity observed for this run.
    pub fn bound_id(&self) -> Result<&str> {
        self.image_id
            .as_deref()
            .context("missing resolved Trino image ID")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactRef {
    pub name: String,
    pub path: PathBuf,
    pub sha256: String,
}

/// Published default chart directories. Copy a role directory before editing it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrinoHelmDirectoriesRef {
    pub coordinator: PathBuf,
    pub worker: PathBuf,
    pub chart: String,
    pub chart_sha256: String,
    pub helm_image_id: String,
    pub helm_version: String,
    pub rendered_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PythonEnvironmentRef {
    pub path: PathBuf,
    pub version: String,
    pub platform: String,
    pub abi: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedReference {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gateway_images: Vec<TrinoImageRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trino_image: Option<TrinoImageRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trino_jdbc_driver: Option<ArtifactRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trino_helm_directories: Option<TrinoHelmDirectoriesRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trino_python_client: Option<PythonEnvironmentRef>,
}

impl ResolvedReference {
    pub fn subset(&self, inputs: &BTreeSet<ReferenceInput>) -> Self {
        Self {
            gateway_images: if inputs.contains(&ReferenceInput::GatewayImages) {
                self.gateway_images.clone()
            } else {
                vec![]
            },
            trino_image: inputs
                .contains(&ReferenceInput::TrinoImage)
                .then(|| self.trino_image.clone())
                .flatten(),
            trino_jdbc_driver: inputs
                .contains(&ReferenceInput::TrinoJdbcDriver)
                .then(|| self.trino_jdbc_driver.clone())
                .flatten(),
            trino_helm_directories: inputs
                .contains(&ReferenceInput::TrinoHelmDirectories)
                .then(|| self.trino_helm_directories.clone())
                .flatten(),
            trino_python_client: inputs
                .contains(&ReferenceInput::TrinoPythonClient)
                .then(|| self.trino_python_client.clone())
                .flatten(),
        }
    }
}

/// Non-image inputs are result files written by explicit fixture provisioning.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceInputsConfig {
    pub trino_jdbc_driver: Option<PathBuf>,
    pub trino_helm_directories: Option<PathBuf>,
    pub trino_python_client: Option<PathBuf>,
}

impl ReferenceInputsConfig {
    fn from_environment() -> Self {
        Self {
            trino_jdbc_driver: std::env::var_os("NOVA_REFERENCE_TRINO_JDBC_RESULT")
                .map(PathBuf::from),
            trino_helm_directories: std::env::var_os("NOVA_REFERENCE_TRINO_HELM_RESULT")
                .map(PathBuf::from),
            trino_python_client: std::env::var_os("NOVA_REFERENCE_TRINO_PYTHON_RESULT")
                .map(PathBuf::from),
        }
    }
}

pub fn resolve(repo_root: &Path, inputs: &BTreeSet<ReferenceInput>) -> Result<ResolvedReference> {
    let config = ReferenceInputsConfig::from_environment();
    resolve_with_config(repo_root, inputs, &config, repo_root)
}

/// Read only the inputs needed by selected members. Relative result paths use
/// the caller's configuration directory, and never trigger acquisition.
pub fn resolve_with_config(
    repo_root: &Path,
    inputs: &BTreeSet<ReferenceInput>,
    config: &ReferenceInputsConfig,
    input_base: &Path,
) -> Result<ResolvedReference> {
    if inputs.is_empty() {
        return Ok(ResolvedReference::default());
    }
    check_static_inputs(repo_root, inputs)?;
    let read_receipt = |path: &Option<PathBuf>, key: &str| -> Result<serde_json::Value> {
        let specified = path
            .as_ref()
            .with_context(|| format!("missing reference_inputs.{key}"))?;
        let path = input_base.join(specified);
        let bytes = fs::read(&path)
            .with_context(|| format!("read reference_inputs.{key} at {}", path.display()))?;
        serde_json::from_slice(&bytes)
            .with_context(|| format!("decode reference_inputs.{key} at {}", path.display()))
    };
    let lock = reference_lock(repo_root)?;
    let mut resolved = ResolvedReference::default();
    for input in inputs {
        match input {
            ReferenceInput::TrinoImage => {
                resolved.trino_image = Some(image_recipe(&lock, "trino")?)
            }
            ReferenceInput::GatewayImages => {
                for name in GATEWAY_IMAGES {
                    resolved.gateway_images.push(image_recipe(&lock, name)?);
                }
            }
            ReferenceInput::TrinoJdbcDriver => {
                let name = required_string(&lock["images"]["trino"], "jdbc_artifact")?;
                let sha256 = required_string(&lock["artifacts"][name], "sha256")?;
                let receipt = read_receipt(&config.trino_jdbc_driver, "trino_jdbc_driver")?;
                let path = Path::new(required_string(&receipt, "artifact_dir")?).join(name);
                ensure!(
                    path.is_absolute() && path.is_file(),
                    "fixture driver path is not an existing absolute file: {}",
                    path.display()
                );
                ensure!(
                    crate::effective_launch_config::sha256_bytes(&fs::read(&path)?) == sha256,
                    "prepared Trino driver digest differs from the declaration: {}",
                    path.display()
                );
                resolved.trino_jdbc_driver = Some(ArtifactRef {
                    name: name.into(),
                    path,
                    sha256: sha256.into(),
                });
            }
            ReferenceInput::TrinoHelmDirectories => {
                let receipt =
                    read_receipt(&config.trino_helm_directories, "trino_helm_directories")?;
                let directories = trino_helm_directories(&receipt)?;
                let name = required_string(
                    &lock["derived_directories"][TRINO_HELM_DIRECTORIES],
                    "chart_artifact",
                )?;
                ensure!(
                    directories.chart_sha256
                        == required_string(&lock["artifacts"][name], "sha256")?,
                    "prepared Trino Helm chart digest differs from the declaration"
                );
                resolved.trino_helm_directories = Some(directories);
            }
            ReferenceInput::TrinoPythonClient => {
                let receipt = read_receipt(&config.trino_python_client, "trino_python_client")?;
                let environment = &receipt["python_environments"]["trino-client"];
                // The venv's bin/python path, not its symlink target, selects local packages.
                let path = PathBuf::from(required_string(environment, "path")?);
                ensure!(
                    path.is_absolute() && path.is_file(),
                    "fixture Python path is not an existing absolute file: {}",
                    path.display()
                );
                let platform = required_string(environment, "platform")?;
                ensure!(
                    platform == python_platform()?
                        && required_string(environment, "version")?
                            == required_string(
                                &lock["python_environments"]["trino-client"]["packages"],
                                "trino"
                            )?,
                    "prepared Trino Python platform or version differs from the declaration"
                );
                resolved.trino_python_client = Some(PythonEnvironmentRef {
                    path,
                    version: required_string(environment, "version")?.into(),
                    platform: platform.into(),
                    abi: required_string(environment, "abi")?.into(),
                });
            }
        }
    }
    Ok(resolved)
}

fn reference_lock(repo_root: &Path) -> Result<serde_json::Value> {
    let declarations = repo_root.join("docker/fixture-inputs/versions.json");
    let lock: serde_json::Value = serde_json::from_slice(
        &fs::read(&declarations).with_context(|| format!("read {}", declarations.display()))?,
    )
    .context("decode reference input declarations")?;
    ensure!(
        lock["schema"] == 1,
        "unsupported reference input declaration schema"
    );
    Ok(lock)
}

/// Selected fixture recipe. The input check binds its alias to a local image
/// ID separately, before the first batch starts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MySqlImageRef {
    pub name: String,
    pub alias: String,
    pub version: String,
    pub platform: String,
}

pub fn mysql_image(repo_root: &Path, line: u8) -> Result<MySqlImageRef> {
    ensure!(matches!(line, 8 | 9), "unsupported MySQL line {line}");
    let lock = reference_lock(repo_root)?;
    let name = format!("mysql-{line}");
    check_image_recipe(&lock, &name)?;
    let recipe = image_recipe(&lock, &name)?;
    ensure!(
        recipe.version.starts_with(&format!("{line}.")),
        "fixture {name} declares a different MySQL line: {}",
        recipe.version
    );
    Ok(MySqlImageRef {
        name,
        alias: recipe.alias,
        version: recipe.version,
        platform: host_platform()?.into(),
    })
}

/// Validate the selected supply recipes without inspecting a cache or invoking a builder.
pub fn check_static_inputs(repo_root: &Path, inputs: &BTreeSet<ReferenceInput>) -> Result<()> {
    if inputs.is_empty() {
        return Ok(());
    }
    let lock = reference_lock(repo_root)?;
    for input in inputs {
        match input {
            ReferenceInput::GatewayImages => {
                for name in GATEWAY_IMAGES {
                    check_image_recipe(&lock, name)?;
                }
            }
            ReferenceInput::TrinoImage => check_image_recipe(&lock, "trino")?,
            ReferenceInput::TrinoJdbcDriver => {
                let name = required_string(&lock["images"]["trino"], "jdbc_artifact")?;
                check_artifact_recipe(&lock, name)?;
            }
            ReferenceInput::TrinoHelmDirectories => {
                let recipe = &lock["derived_directories"][TRINO_HELM_DIRECTORIES];
                ensure!(
                    recipe["recipe"] == "trino-helm",
                    "missing Trino Helm directory recipe"
                );
                check_image_recipe(&lock, required_string(recipe, "helm_image")?)?;
                check_artifact_recipe(&lock, required_string(recipe, "chart_artifact")?)?;
            }
            ReferenceInput::TrinoPythonClient => {
                let recipe = &lock["python_environments"]["trino-client"];
                required_string(recipe, "python_version")?;
                let platform = python_platform()?;
                ensure!(
                    recipe["distribution"] == "trino"
                        && recipe["variants"][platform]["platform"] == platform
                        && recipe["package_artifacts"]["trino"]
                            .as_str()
                            .is_some_and(|name| lock["artifacts"][name].is_object()),
                    "missing locked Trino Python client recipe for {platform}"
                );
            }
        }
    }
    Ok(())
}

pub fn python_client_version(repo_root: &Path) -> Result<String> {
    let lock = reference_lock(repo_root)?;
    Ok(required_string(
        &lock["python_environments"]["trino-client"],
        "python_version",
    )?
    .into())
}

/// Only System DB-API runners require the prepared interpreter on the host.
/// Invoke the venv symlink itself. Resolving its target selects different packages.
pub fn check_python_client(repo_root: &Path, client: &PythonEnvironmentRef) -> Result<()> {
    let output = std::process::Command::new(&client.path)
        .args(["-I", "-B", "-c", r#"
import json, platform, sys, sysconfig
from importlib.metadata import version
from trino import dbapi
print(json.dumps([sys.executable, sys.implementation.name,
                  ".".join(map(str, sys.version_info[:2])),
                  platform.system().lower() + "/" + {"x86_64":"amd64", "aarch64":"arm64"}.get(platform.machine(), platform.machine()),
                  sysconfig.get_config_var("SOABI"), version("trino")]))
"#])
        .output()
        .context("invoke prepared Trino Python interpreter")?;
    ensure!(
        output.status.success(),
        "prepared interpreter could not import trino.dbapi"
    );
    let facts: serde_json::Value = serde_json::from_slice(&output.stdout)
        .context("decode Trino Python interpreter identity")?;
    check_python_identity(client, &python_client_version(repo_root)?, &facts)
}

fn check_python_identity(
    client: &PythonEnvironmentRef,
    version: &str,
    facts: &serde_json::Value,
) -> Result<()> {
    ensure!(
        facts
            == &serde_json::json!([
                client.path,
                "cpython",
                version,
                client.platform,
                client.abi,
                client.version
            ]),
        "Trino Python interpreter, platform, ABI or package differs from the prepared client"
    );
    Ok(())
}

/// The Python client runs on the host itself, unlike the reference images.
fn python_platform() -> Result<&'static str> {
    Ok(match (std::env::consts::OS, std::env::consts::ARCH) {
        ("macos", "aarch64") => "darwin/arm64",
        ("linux", _) => host_platform()?,
        (os, architecture) => {
            anyhow::bail!("unsupported Trino Python client host {os}/{architecture}")
        }
    })
}

pub fn host_platform() -> Result<&'static str> {
    Ok(match std::env::consts::ARCH {
        "x86_64" => "linux/amd64",
        "aarch64" => "linux/arm64",
        architecture => anyhow::bail!("unsupported reference image architecture {architecture}"),
    })
}

const GATEWAY_IMAGES: [&str; 2] = ["trino-gateway", "gateway-postgres"];

fn image_recipe(lock: &serde_json::Value, name: &str) -> Result<TrinoImageRef> {
    let image = &lock["images"][name];
    let variant = &image["variants"][host_platform()?];
    let field = |key: &str| {
        required_string(
            if variant.get(key).is_some() {
                variant
            } else {
                image
            },
            key,
        )
    };
    Ok(TrinoImageRef {
        alias: field("alias")?.into(),
        version: field("version")?.into(),
        image_id: None,
    })
}

fn check_image_recipe(lock: &serde_json::Value, name: &str) -> Result<()> {
    let platform = host_platform()?;
    let image = &lock["images"][name];
    let variant = image["variants"][platform]
        .as_object()
        .with_context(|| format!("reference image {name} has no {platform} variant"))?;
    ensure!(
        variant
            .get("platform")
            .is_none_or(|declared| declared == platform),
        "reference image {name} declares a different platform in its {platform} variant"
    );
    let value = |field| variant.get(field).or_else(|| image.get(field));
    for field in ["alias", "source", "version"] {
        ensure!(
            value(field)
                .and_then(serde_json::Value::as_str)
                .is_some_and(|text| !text.trim().is_empty()),
            "reference image {name} omitted {field}",
        );
    }
    if let Some(digest) = value("digest") {
        ensure!(
            digest
                .as_str()
                .and_then(|digest| digest.strip_prefix("sha256:"))
                .is_some_and(|digest| is_lower_hex(digest, 64)),
            "invalid reference image digest for {name}/{platform}",
        );
    }
    if let Some(check) = value("creation_check") {
        ensure!(
            check == "trino-cli-version",
            "unknown reference image creation check for {name}/{platform}",
        );
    }
    Ok(())
}

fn is_lower_hex(value: &str, width: usize) -> bool {
    value.len() == width
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn check_artifact_recipe(lock: &serde_json::Value, name: &str) -> Result<()> {
    ensure!(
        matches!(
            Path::new(name).components().collect::<Vec<_>>().as_slice(),
            [std::path::Component::Normal(_)]
        ),
        "invalid reference artifact filename {name:?}"
    );
    let artifact = &lock["artifacts"][name];
    required_string(artifact, "url")?;
    ensure!(
        artifact["bytes"].as_u64().is_some_and(|bytes| bytes > 0),
        "reference artifact {name} has no positive declared size"
    );
    for (key, width) in [("sha1", 40), ("sha256", 64)] {
        let digest = required_string(artifact, key)?;
        ensure!(
            is_lower_hex(digest, width),
            "reference artifact {name} has an invalid {key}"
        );
    }
    Ok(())
}

fn required_string<'a>(value: &'a serde_json::Value, name: &str) -> Result<&'a str> {
    value[name]
        .as_str()
        .filter(|value| !value.trim().is_empty())
        .with_context(|| format!("reference input omitted {name}"))
}

const TRINO_HELM_DIRECTORIES: &str = "trino-helm-directories";

fn trino_helm_directories(result: &serde_json::Value) -> Result<TrinoHelmDirectoriesRef> {
    let directories = &result["derived_directories"][TRINO_HELM_DIRECTORIES];
    let coordinator = PathBuf::from(required_string(directories, "coordinator")?);
    let worker = PathBuf::from(required_string(directories, "worker")?);
    for path in [&coordinator, &worker] {
        ensure!(
            path.is_absolute() && path.is_dir(),
            "fixture builder role path is not an existing absolute directory: {}",
            path.display()
        );
    }
    ensure!(
        coordinator != worker,
        "fixture builder returned one directory for both roles"
    );
    Ok(TrinoHelmDirectoriesRef {
        coordinator,
        worker,
        chart: required_string(directories, "chart")?.to_owned(),
        chart_sha256: required_string(directories, "chart_sha256")?.to_owned(),
        helm_image_id: required_string(directories, "helm_image_id")?.to_owned(),
        helm_version: required_string(directories, "helm_version")?.to_owned(),
        rendered_sha256: required_string(directories, "rendered_sha256")?.to_owned(),
    })
}

#[cfg(test)]
mod tests;
