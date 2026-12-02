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

//! Resolve declared reference inputs once, through the fixture input builder.
// Design: ADR-0231 (docs/adr/ADR-0231-reference-inputs-declared-once-and-bound-per-run.md)
use crate::fixture_run::{FixturePolicy, RunBudget};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReferenceInput {
    TrinoImage,
    TrinoJdbcDriver,
    TrinoHelmDirectories,
    TrinoPythonClient,
    MysqlClientImage,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrinoImageRef {
    pub alias: String,
    pub image_id: String,
    pub version: String,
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MysqlClientImageRef {
    pub alias: String,
    pub image_id: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedReference {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trino_image: Option<TrinoImageRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trino_jdbc_driver: Option<ArtifactRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trino_helm_directories: Option<TrinoHelmDirectoriesRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trino_python_client: Option<PythonEnvironmentRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mysql_client_image: Option<MysqlClientImageRef>,
}

impl ResolvedReference {
    pub fn subset(&self, inputs: &BTreeSet<ReferenceInput>) -> Self {
        Self {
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
            mysql_client_image: inputs
                .contains(&ReferenceInput::MysqlClientImage)
                .then(|| self.mysql_client_image.clone())
                .flatten(),
        }
    }
}

/// Standalone consumers inherit the existing fixture context or policy budget.
pub fn resolve(repo_root: &Path, inputs: &BTreeSet<ReferenceInput>) -> Result<ResolvedReference> {
    if inputs.is_empty() {
        return Ok(ResolvedReference::default());
    }
    let budget = RunBudget::from_environment(FixturePolicy::from_environment()?.max_run_seconds)?;
    resolve_until(repo_root, inputs, &budget)
}

/// Runner consumers retain their original cumulative run and cleanup clocks.
pub fn resolve_until(
    repo_root: &Path,
    inputs: &BTreeSet<ReferenceInput>,
    budget: &RunBudget,
) -> Result<ResolvedReference> {
    resolve_with_builder(
        repo_root,
        inputs,
        budget,
        &repo_root.join("docker/fixture-inputs/provision.sh"),
    )
}

/// Check selected, already supplied reference inputs. This uses only the
/// pinned declaration, Docker image inspection, and local artifact bytes.
/// Provisioning and binding the final identity belong to execution.
pub fn check_static_inputs(repo_root: &Path, inputs: &BTreeSet<ReferenceInput>) -> Result<()> {
    if inputs.is_empty() {
        return Ok(());
    }
    let declarations = repo_root.join("docker/fixture-inputs/versions.json");
    let lock: serde_json::Value = serde_json::from_slice(
        &fs::read(&declarations).with_context(|| format!("read {}", declarations.display()))?,
    )
    .context("decode reference input declarations")?;
    let trino = &lock["images"]["trino"];
    if inputs.contains(&ReferenceInput::TrinoImage) {
        let platform = match std::env::consts::ARCH {
            "x86_64" => "linux/amd64",
            "aarch64" => "linux/arm64",
            architecture => {
                anyhow::bail!("unsupported Trino reference architecture {architecture}")
            }
        };
        let alias = required_string(&trino["variants"][platform], "alias")?;
        let output = std::process::Command::new("docker")
            .args([
                "image",
                "inspect",
                "--format",
                "{{.Os}}/{{.Architecture}} {{.Id}}",
                alias,
            ])
            .output()
            .context("inspect pre-supplied Trino reference image")?;
        let result = String::from_utf8_lossy(&output.stdout);
        let identity = result.trim().split_once(' ');
        ensure!(
            output.status.success()
                && identity.is_some_and(|(actual, id)| actual == platform && !id.is_empty()),
            "missing pre-supplied Trino reference image {alias} for {platform}"
        );
    }
    if inputs.contains(&ReferenceInput::TrinoJdbcDriver) {
        let name = required_string(trino, "jdbc_artifact")?;
        ensure!(
            matches!(
                Path::new(name).components().collect::<Vec<_>>().as_slice(),
                [std::path::Component::Normal(_)]
            ),
            "invalid Trino JDBC reference filename {name:?}"
        );
        let declaration = &lock["artifacts"][name];
        let size = declaration["bytes"]
            .as_u64()
            .context("Trino JDBC reference has no declared size")?;
        let expected_sha256 = required_string(declaration, "sha256")?;
        let cache = std::env::var_os("XDG_CACHE_HOME")
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cache")))
            .context("local reference store requires XDG_CACHE_HOME or HOME")?;
        let jar = cache.join("novarocks/fixture-inputs/artifacts").join(name);
        let mut file = File::open(&jar)
            .with_context(|| format!("inspect pre-supplied Trino JDBC driver {}", jar.display()))?;
        let metadata = file.metadata()?;
        ensure!(
            metadata.is_file() && metadata.len() == size,
            "pre-supplied Trino JDBC driver has an invalid file or size: {}",
            jar.display()
        );
        let mut digest = Sha256::new();
        std::io::copy(&mut file, &mut digest)?;
        ensure!(
            format!("{:x}", digest.finalize()) == expected_sha256,
            "pre-supplied Trino JDBC driver has an invalid SHA-256: {}",
            jar.display()
        );
    }
    Ok(())
}

fn required_string<'a>(value: &'a serde_json::Value, name: &str) -> Result<&'a str> {
    value[name]
        .as_str()
        .filter(|value| !value.trim().is_empty())
        .with_context(|| format!("fixture builder result omitted {name}"))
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

pub(crate) fn resolve_with_builder(
    repo_root: &Path,
    inputs: &BTreeSet<ReferenceInput>,
    budget: &RunBudget,
    builder: &Path,
) -> Result<ResolvedReference> {
    let mut resolved = ResolvedReference::default();
    for input in inputs {
        let declaration = if *input == ReferenceInput::TrinoJdbcDriver {
            Some(serde_json::from_slice::<serde_json::Value>(&fs::read(
                repo_root.join("docker/fixture-inputs/versions.json"),
            )?)?)
        } else {
            None
        };
        let artifact_name = declaration
            .as_ref()
            .map(|value| required_string(&value["images"]["trino"], "jdbc_artifact"))
            .transpose()?;
        let consumer = match input {
            ReferenceInput::TrinoImage => "image:trino".to_owned(),
            ReferenceInput::TrinoJdbcDriver => {
                format!("artifact:{}", artifact_name.expect("driver declaration"))
            }
            ReferenceInput::TrinoHelmDirectories => format!("directory:{TRINO_HELM_DIRECTORIES}"),
            ReferenceInput::TrinoPythonClient => "python:trino-client".to_owned(),
            ReferenceInput::MysqlClientImage => "mysql-client-image".to_owned(),
        };
        // Keep both channels and the original invocation even if spawn or JSON decoding fails.
        let evidence_root = repo_root.join("logs/reference-inputs");
        fs::create_dir_all(&evidence_root)?;
        let directory = tempfile::Builder::new()
            .prefix("resolution-")
            .tempdir_in(&evidence_root)?
            .keep();
        let result_path = directory.join("result.json");
        let stdout_path = directory.join("stdout.log");
        let stderr_path = directory.join("stderr.log");
        let mut command = if *input == ReferenceInput::MysqlClientImage {
            novarocks_test_support::ManagedCommand::new(
                repo_root.join("docker/mysql-state-store/resolve-image.sh"),
            )
        } else {
            let mut command = novarocks_test_support::ManagedCommand::new(builder);
            command.arg("--consumer").arg(&consumer);
            command
        };
        command
            .current_dir(repo_root)
            .arg("--result")
            .arg(&result_path)
            .terminate_at(budget.work_deadline(), budget.deadline())
            .observe_group_exit_until(budget.deadline());
        fs::write(directory.join("command.txt"), format!("{command:?}\n"))?;
        let evidence = format!(
            "command={}; stdout={}; stderr={}",
            directory.join("command.txt").display(),
            stdout_path.display(),
            stderr_path.display()
        );
        let outcome = novarocks_test_support::capture_command_until(
            command,
            File::create(&stdout_path)?,
            File::create(&stderr_path)?,
            budget.deadline(),
        )
        .with_context(|| format!("reference input {consumer} failed; {evidence}"))?;
        ensure!(
            outcome.output.status.success()
                && !outcome.timed_out
                && outcome.failures.is_empty()
                && outcome.group_exit_observed(),
            "reference input {consumer} failed: status={}, timeout={}, actual_group_exit={}, cleanup={:?}; {evidence}; monitor={}",
            outcome.output.status,
            outcome.timed_out,
            outcome.group_exit_observed(),
            outcome.failures,
            outcome.diagnostic_root().display()
        );
        let result = (|| -> Result<()> {
            // stdout is diagnostic text and must never be interpreted as JSON.
            let value: serde_json::Value = serde_json::from_slice(
                &fs::read(&result_path).context("read fixture builder result file")?,
            )
            .context("decode fixture builder result file")?;
            match input {
                ReferenceInput::TrinoImage => {
                    let image = &value["images"]["trino"];
                    resolved.trino_image = Some(TrinoImageRef {
                        alias: required_string(image, "alias")?.to_owned(),
                        image_id: required_string(image, "image_id")?.to_owned(),
                        version: required_string(image, "version")?.to_owned(),
                    });
                }
                ReferenceInput::TrinoHelmDirectories => {
                    resolved.trino_helm_directories = Some(trino_helm_directories(&value)?);
                }
                ReferenceInput::TrinoJdbcDriver => {
                    let name = artifact_name.expect("driver declaration");
                    let path = Path::new(required_string(&value, "artifact_dir")?).join(name);
                    ensure!(
                        path.is_absolute() && path.is_file(),
                        "fixture builder driver path is not an existing absolute file: {}",
                        path.display()
                    );
                    resolved.trino_jdbc_driver = Some(ArtifactRef {
                        name: name.to_owned(),
                        path,
                        sha256: required_string(
                            &declaration.as_ref().expect("driver declaration")["artifacts"][name],
                            "sha256",
                        )?
                        .to_owned(),
                    });
                }
                ReferenceInput::TrinoPythonClient => {
                    let environment = &value["python_environments"]["trino-client"];
                    // Keep the venv's invocation path. Canonicalizing bin/python
                    // would resolve its symlink to the base interpreter.
                    let path = PathBuf::from(required_string(environment, "path")?);
                    ensure!(
                        path.is_absolute() && path.is_file(),
                        "fixture builder Python path is not an existing absolute file: {}",
                        path.display()
                    );
                    resolved.trino_python_client = Some(PythonEnvironmentRef {
                        path,
                        version: required_string(environment, "version")?.to_owned(),
                        platform: required_string(environment, "platform")?.to_owned(),
                        abi: required_string(environment, "abi")?.to_owned(),
                    });
                }
                ReferenceInput::MysqlClientImage => {
                    resolved.mysql_client_image = Some(MysqlClientImageRef {
                        alias: required_string(&value, "alias")?.to_owned(),
                        image_id: required_string(&value, "image_id")?.to_owned(),
                    });
                }
            }
            Ok(())
        })();
        result.with_context(|| format!("reference input {consumer} result failed; {evidence}"))?;
    }
    Ok(resolved)
}

#[cfg(test)]
mod tests;
