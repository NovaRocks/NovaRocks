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
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use anyhow::{Context, Result, ensure};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    CrossProcessRootReplyFaultConfig, CrossProcessRpcFaultProxyConfig, LaunchProfile,
    build_novarocks_command_with_profile, test_sessions::capture_command,
};

const ARTIFACT_SCHEMA_VERSION: u8 = 4;
const PRODUCT_SCHEMA_VERSION: u64 = 2;
const MAX_PRINT_CONFIG_BYTES: u64 = 32 * 1024 * 1024;
const FIXED_NO_PROXY: &str = "127.0.0.1,localhost";
const FORMAL_SECRET_ENVIRONMENT: &[&str] = &[
    "AWS_S3_ACCESS_KEY_ID",
    "AWS_S3_SECRET_ACCESS_KEY",
    "NOVAROCKS_PREPARATION_DIAGNOSTIC_SECRET",
    "NOVAROCKS_SYSTEM_RPC_TRUST_SECRET",
    "NOVAROCKS_INTERNAL_COMMUNICATION_SHARED_SECRET",
    "NOVAROCKS_UEA1_PERF_S3_ACCESS_KEY_ID",
    "NOVAROCKS_UEA1_PERF_S3_SECRET_ACCESS_KEY",
    "NOVAROCKS_UEA4A4_S3_ACCESS_KEY_ID",
    "NOVAROCKS_UEA4A4_S3_SECRET_ACCESS_KEY",
    "NOVAROCKS_UEA4A2_S3_ACCESS_KEY_ID",
    "NOVAROCKS_UEA4A2_S3_SECRET_ACCESS_KEY",
    "NOVAROCKS_UEA4A3_S3_ACCESS_KEY_ID",
    "NOVAROCKS_UEA4A3_S3_SECRET_ACCESS_KEY",
    "NOVAROCKS_UEA4G_FIXTURE_ACCESS",
    "NOVAROCKS_UEA4G_FIXTURE_SECRET",
];

/// Evidence from the product preparation path and the exact harness launch profile.
#[derive(Debug, Clone)]
pub struct EffectiveLaunchConfigEvidence {
    artifact_bytes: Vec<u8>,
    artifact_sha256: String,
    runtime_dir: PathBuf,
}

impl EffectiveLaunchConfigEvidence {
    pub fn artifact_bytes(&self) -> &[u8] {
        &self.artifact_bytes
    }

    pub fn artifact_sha256(&self) -> &str {
        &self.artifact_sha256
    }

    pub fn semantics_sha256(&self) -> &str {
        &self.artifact_sha256
    }

    pub fn runtime_dir(&self) -> &Path {
        &self.runtime_dir
    }
}

pub(crate) struct EffectiveLaunchConfigInput<'a> {
    pub binary: &'a Path,
    pub launch_profile: LaunchProfile,
    pub runtime_dir: &'a Path,
    pub working_directory: Option<&'a Path>,
    pub deadline: Instant,
    pub coordinator_config: &'a Path,
    pub worker_configs: &'a [PathBuf],
    pub coordinator_environment: &'a BTreeMap<String, String>,
    pub backend_environments: &'a [BTreeMap<String, String>],
    pub rpc_proxy_config: &'a CrossProcessRpcFaultProxyConfig,
    pub rpc_root_reply_fault: Option<&'a CrossProcessRootReplyFaultConfig>,
}

#[derive(Serialize)]
struct Artifact {
    schema_version: u8,
    semantics: EffectiveLaunchConfigSemantics,
}

#[derive(Serialize)]
struct EffectiveLaunchConfigSemantics {
    launch_profile: &'static str,
    cluster_size: usize,
    fixed_environment: BTreeMap<&'static str, &'static str>,
    child_environment: ChildEnvironmentContract,
    native_proxy: RpcProxyContract,
    roles: Vec<RoleConfigSemantics>,
}

#[derive(Debug, Serialize)]
struct ChildEnvironmentContract {
    coordinator: Vec<EnvironmentBinding>,
    backends: Vec<Vec<EnvironmentBinding>>,
}

#[derive(Debug, Serialize)]
struct EnvironmentBinding {
    name: String,
    classification: EnvironmentClassification,
    present: bool,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "kebab-case")]
enum EnvironmentClassification {
    SecretPresence,
    NonFormalUnsealed,
}

#[derive(Debug, Serialize)]
struct RpcProxyContract {
    backends: Vec<RpcProxyBackendContract>,
    #[serde(skip_serializing_if = "Option::is_none")]
    root_reply_message_fault: Option<serde_json::Value>,
}

#[derive(Debug, Serialize)]
struct RpcProxyBackendContract {
    backend_index: usize,
    retained_byte_limit: u64,
}

#[derive(Serialize)]
struct RoleConfigSemantics {
    role: &'static str,
    backend_index: Option<usize>,
    effective_config: Value,
}

pub(crate) fn build_effective_launch_config_evidence(
    input: EffectiveLaunchConfigInput<'_>,
) -> Result<EffectiveLaunchConfigEvidence> {
    ensure!(
        input.worker_configs.len() == input.backend_environments.len(),
        "effective launch config requires one environment per backend"
    );
    let child_environment = ChildEnvironmentContract {
        coordinator: environment_contract(input.launch_profile, input.coordinator_environment)?,
        backends: input
            .backend_environments
            .iter()
            .map(|environment| environment_contract(input.launch_profile, environment))
            .collect::<Result<_>>()?,
    };
    let native_proxy = RpcProxyContract {
        backends: input
            .rpc_proxy_config
            .backend_retained_byte_limits
            .iter()
            .map(
                |(&backend_index, &retained_byte_limit)| RpcProxyBackendContract {
                    backend_index,
                    retained_byte_limit,
                },
            )
            .collect(),
        root_reply_message_fault: input.rpc_root_reply_fault.map(|root| {
            serde_json::json!({
                "backend_indices":root.backend_indices,
                "controller":"shared-one-target-slot-global-connection-stream-owned-buffer-bounds",
                "actor":root.bounds.semantics(),
                "exchange_authorization":"original-test-session-and-exact-live-backend-subject-process-roster",
                "exchange_target_admission":"runner-matches-selected-statement-task-stream-sequence-or-subscription-generation",
                "exchange_hold":"all-exact-unit-retries-before-upstream-dispatch-until-explicit-release",
                "exchange_ack_loss":"only-after-real-custody-receipt-never-synthetic-admission",
                "control_tcp_budget":"original_backend_retained_byte_limit_separate_from_actor"
            })
        }),
    };

    let root = input.runtime_dir.join("effective-config");
    fs::create_dir(&root)?;
    let mut roles = Vec::with_capacity(input.worker_configs.len() + 1);
    roles.push(capture_role(
        &input,
        &root,
        None,
        input.coordinator_config,
        input.coordinator_environment,
    )?);
    for (index, (directory, environment)) in input
        .worker_configs
        .iter()
        .zip(input.backend_environments)
        .enumerate()
    {
        roles.push(capture_role(
            &input,
            &root,
            Some(index),
            directory,
            environment,
        )?);
    }
    let artifact = Artifact {
        schema_version: ARTIFACT_SCHEMA_VERSION,
        semantics: EffectiveLaunchConfigSemantics {
            launch_profile: match input.launch_profile {
                LaunchProfile::FaultScenario => "fault-scenario",
                LaunchProfile::Performance => "performance",
            },
            cluster_size: input.worker_configs.len(),
            fixed_environment: [("NO_PROXY", FIXED_NO_PROXY)].into(),
            child_environment,
            native_proxy,
            roles,
        },
    };
    let artifact_bytes = serde_json::to_vec_pretty(&artifact)?;
    Ok(EffectiveLaunchConfigEvidence {
        artifact_sha256: sha256_bytes(&artifact_bytes),
        artifact_bytes,
        runtime_dir: input.runtime_dir.to_path_buf(),
    })
}

fn capture_role(
    input: &EffectiveLaunchConfigInput<'_>,
    root: &Path,
    index: Option<usize>,
    directory: &Path,
    environment: &BTreeMap<String, String>,
) -> Result<RoleConfigSemantics> {
    let role = if index.is_none() {
        "coordinator"
    } else {
        "worker"
    };
    let slot = index.map_or_else(|| role.to_owned(), |index| format!("worker-{index}"));
    let emitted = root.join(format!("{slot}.json"));
    let stderr = root.join(format!("{slot}.stderr"));
    let launch =
        build_novarocks_command_with_profile(input.binary, directory, input.launch_profile);
    let mut command = Command::new(launch.get_program());
    command
        .args(launch.get_args())
        .args(["--print-config", "--format", "json"]);
    if input.launch_profile == LaunchProfile::Performance {
        command.env_clear();
    }
    for (key, value) in launch.get_envs() {
        match value {
            Some(value) => {
                command.env(key, value);
            }
            None => {
                command.env_remove(key);
            }
        }
    }
    command.env("TZ", "UTC");
    command.envs(environment);
    if let Some(working_directory) = input.working_directory {
        command.current_dir(working_directory);
    }
    let capture = capture_command(
        command,
        input.deadline,
        root,
        MAX_PRINT_CONFIG_BYTES,
        "print-config",
    )?;
    capture
        .stdout
        .persist_noclobber(&emitted)
        .with_context(|| format!("preserve {slot} product configuration JSON"))?;
    capture
        .stderr
        .persist_noclobber(&stderr)
        .with_context(|| format!("preserve {slot} configuration stderr"))?;
    let status = capture
        .status_result
        .with_context(|| format!("reap {slot} configuration probe"))?;
    ensure!(
        capture.primary.is_none(),
        "{slot} print-config failed: {:?}; evidence={}",
        capture.primary,
        emitted.display()
    );
    let effective_config = decode_config(&fs::read(&emitted)?, role, status.success())
        .with_context(|| {
            format!(
                "{slot} configuration preparation; evidence={}",
                emitted.display()
            )
        })?;
    Ok(RoleConfigSemantics {
        role,
        backend_index: index,
        effective_config,
    })
}

fn decode_config(raw: &[u8], role: &str, successful: bool) -> Result<Value> {
    let doc: Value = serde_json::from_slice(raw).context("decode product configuration report")?;
    ensure!(
        doc["schema_version"].as_u64() == Some(PRODUCT_SCHEMA_VERSION),
        "unsupported product configuration report schema"
    );
    if !successful && doc["outcome"] == "rejected" {
        anyhow::bail!("product rejected configuration: {}", doc["diagnostics"]);
    }
    ensure!(
        successful && doc["outcome"] == "prepared",
        "configuration probe status does not agree with the product outcome"
    );
    ensure!(
        doc["roles"]
            .as_array()
            .is_some_and(|roles| roles.len() == 1 && roles[0]["role"] == role),
        "configuration report does not describe the requested role"
    );
    Ok(doc)
}

fn environment_contract(
    launch_profile: LaunchProfile,
    environment: &BTreeMap<String, String>,
) -> Result<Vec<EnvironmentBinding>> {
    environment
        .iter()
        .map(|(name, value)| {
            ensure!(
                !value.is_empty(),
                "child environment {name} must not be empty"
            );
            let classification = match launch_profile {
                LaunchProfile::Performance => FORMAL_SECRET_ENVIRONMENT.contains(&name.as_str())
                    .then_some(EnvironmentClassification::SecretPresence)
                    .with_context(|| {
                    format!(
                        "performance child environment {name} has no typed allowlist classification"
                    )
                })?,
                LaunchProfile::FaultScenario => EnvironmentClassification::NonFormalUnsealed,
            };
            Ok(EnvironmentBinding {
                name: name.clone(),
                classification,
                present: true,
            })
        })
        .collect()
}

pub(crate) fn sha256_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retains_the_product_configuration_report() {
        let input = br#"{"schema_version":2,"outcome":"prepared","roles":[{"role":"coordinator","properties":[{"key":"query.max-memory","value":{"state":"unavailable","text":null}}]}],"diagnostics":[]}"#;
        let report = decode_config(input, "coordinator", true).unwrap();
        assert_eq!(
            report["roles"][0]["properties"][0]["key"],
            "query.max-memory"
        );
        assert!(decode_config(input, "worker", true).is_err());
        assert!(decode_config(input, "coordinator", false).is_err());
        let old = br#"{"schema_version":1,"outcome":"prepared","roles":[{"role":"coordinator"}]}"#;
        assert!(decode_config(old, "coordinator", true).is_err());
    }

    #[test]
    fn failed_preparation_returns_the_exact_product_diagnostic() {
        let input = br#"{"schema_version":2,"outcome":"rejected","roles":[{"role":"worker"}],"diagnostics":[{"code":"unsupported","key":"plugin.dir"}]}"#;
        let error = decode_config(input, "worker", false).unwrap_err();
        assert_eq!(
            error.to_string(),
            r#"product rejected configuration: [{"code":"unsupported","key":"plugin.dir"}]"#
        );
    }
}
