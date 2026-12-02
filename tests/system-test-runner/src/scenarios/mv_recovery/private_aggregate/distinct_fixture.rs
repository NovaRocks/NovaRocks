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

use super::*;
use serde_json::json;
use std::collections::BTreeSet;

#[derive(serde::Serialize)]
pub(super) struct Publication<'a> {
    pub(super) source_uuid: &'a str,
    pub(super) state: &'a str,
    pub(super) state_uuid: &'a str,
    pub(super) storage: &'a str,
    pub(super) result_uuid: &'a str,
    pub(super) source_from: i64,
    pub(super) source_to: i64,
    pub(super) state_from: i64,
    pub(super) state_to: i64,
    pub(super) result_from: i64,
    pub(super) result_to: i64,
}

impl Publication<'_> {
    pub(super) fn render(&self, template: &str) -> Result<String> {
        ensure!(
            self.state
                .strip_prefix("__novarocks_mv_state_")
                .is_some_and(|suffix| suffix.len() == 32
                    && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()))
        );
        Ok(template
            .replace("__SOURCE_UUID__", self.source_uuid)
            .replace("__STATE__", self.state)
            .replace("__STATE_UUID__", self.state_uuid)
            .replace("__RESULT_NAME__", self.storage)
            .replace("__RESULT_UUID__", self.result_uuid)
            .replace("__SOURCE_FROM__", &self.source_from.to_string())
            .replace("__SOURCE_TO__", &self.source_to.to_string())
            .replace("__STATE_FROM__", &self.state_from.to_string())
            .replace("__STATE_TO__", &self.state_to.to_string())
            .replace("__RESULT_FROM__", &self.result_from.to_string())
            .replace("__RESULT_TO__", &self.result_to.to_string()))
    }
}

pub(super) fn require_parent(metadata: &Value, snapshot: i64, parent: i64) -> Result<()> {
    ensure!(
        metadata["snapshots"]
            .as_array()
            .is_some_and(
                |snapshots| snapshots
                    .iter()
                    .any(
                        |candidate| candidate["snapshot-id"].as_i64() == Some(snapshot)
                            && candidate["parent-snapshot-id"].as_i64() == Some(parent)
                    )
            ),
        "snapshot {snapshot} does not descend directly from original {parent}"
    );
    Ok(())
}

pub(super) fn uuid(metadata: &Value) -> Result<&str> {
    let id = metadata["table-uuid"]
        .as_str()
        .context("the fixture table has no exact UUID")?;
    ensure!(
        id.len() == 36
            && id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
    );
    Ok(id)
}

pub(super) fn manifest_paths(stdout: &str, prefix: &str) -> Result<BTreeSet<String>> {
    stdout
        .lines()
        .map(str::trim)
        .filter_map(|line| line.strip_prefix(prefix))
        .map(|uri| {
            let (_, object) = uri
                .split_once("://")
                .context("Spark manifest file path has no URI scheme")?;
            Ok(format!("/{object}"))
        })
        .collect()
}

/// The relay reports the HTTP path, while Spark reports the Iceberg object
/// location. This fixture writes only direct integral k partition components.
pub(super) fn integral_k_paths(paths: &BTreeSet<String>) -> BTreeSet<String> {
    paths
        .iter()
        .map(|path| {
            path.split('/')
                .map(|component| {
                    let value = component
                        .strip_prefix("k%3D")
                        .or_else(|| component.strip_prefix("k%3d"));
                    if let Some(value) = value.filter(|value| value.parse::<i64>().is_ok()) {
                        std::borrow::Cow::Owned(format!("k={value}"))
                    } else {
                        std::borrow::Cow::Borrowed(component)
                    }
                })
                .collect::<Vec<_>>()
                .join("/")
        })
        .collect()
}

#[cfg(unix)]
pub(super) fn run_manifest_oracle<T>(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    artifact_name: &str,
    scala: &str,
    observe: impl FnOnce(&str) -> Result<(T, Value)>,
) -> Result<T> {
    use novarocks_test_support::{ManagedCommand, capture_command_until};
    use std::os::unix::fs::OpenOptionsExt;

    let artifact = context.scenario_root().join(artifact_name);
    fs::create_dir(&artifact)?;
    let path = artifact.join("manifest-oracle.scala");
    fs::write(&path, scala)?;
    let program =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docker/iceberg-rest/spark-shell.sh");
    let spark = fixture.rest_fixture();
    let environment = spark.runtime_env_file()?;
    let workspace = spark.workspace_root();
    let mut managed = ManagedCommand::new(&program);
    managed
        .arg(&path)
        .env("NOVA_ENV_REST_ENV_FILE", &environment)
        .env("NOVAROCKS_WORKSPACE_ROOT", workspace)
        .observe_group_exit_until(context.deadline());
    fs::write(
        artifact.join("oracle-command.json"),
        serde_json::to_vec_pretty(&json!({
            "program":program, "arguments":[path], "environment_locators":{
                "NOVA_ENV_REST_ENV_FILE":environment, "NOVAROCKS_WORKSPACE_ROOT":workspace,
            },
        }))?,
    )?;
    let log = |name| {
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(artifact.join(name))
    };
    let out = capture_command_until(
        managed,
        log("oracle.stdout")?,
        log("oracle.stderr")?,
        context.deadline(),
    )?;
    let observed = observe(&String::from_utf8_lossy(&out.output.stdout));
    fs::write(
        artifact.join("oracle-exit.json"),
        serde_json::to_vec_pretty(&json!({
            "exit":out.output.status.code(), "local_group_exited":out.group_exit_observed(),
            "failures":out.failures, "timed_out":out.timed_out,
            "observation": observed.as_ref().ok().map(|(_, evidence)| evidence),
            "observation_failure": observed.as_ref().err().map(|error| format!("{error:#}")),
        }))?,
    )?;
    ensure!(
        out.output.status.success()
            && !out.timed_out
            && out.group_exit_observed()
            && out.failures.is_empty(),
        "the independent Spark manifest oracle did not complete naturally: {artifact:?}"
    );
    let (result, _) = observed?;
    out.release_diagnostics()?;
    Ok(result)
}

#[cfg(not(unix))]
pub(super) fn run_manifest_oracle<T>(
    _: &ScenarioContext,
    _: &ManagedMvRestFixture,
    _: &str,
    _: &str,
    _: impl FnOnce(&str) -> Result<(T, Value)>,
) -> Result<T> {
    bail!("independent Iceberg manifest evidence requires the Unix fixture runner")
}
