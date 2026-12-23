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

//! Receipt-bound repository tools on the ordinary topology.
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnv, ScenarioFeatures,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{LaunchProfile, TestClusterOwner};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use serde_json::{Value, json};
use std::{
    fs,
    path::PathBuf,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

const WORKERS: usize = 3;
const TOOL_RECEIPT: ScenarioEnv = ScenarioEnv::required_file(
    "NOVA_CI_ARTIFACT_RECEIPT",
    "bound repository tool artifact receipt",
);
const PROBE: &str = "tests/system-test-runner/fixtures/trino_query_probe.py";

#[derive(Default)]
pub(super) struct QueryTool;
impl Scenario for QueryTool {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("trino.client")
    }

    fn name(&self) -> &'static str {
        "tools/trino-query"
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(WORKERS)
            .with_programs(&["python3"])
            .with_environment(&[TOOL_RECEIPT])
            .with_heavy(super::declarations::EXPLICIT_DISTRIBUTED);
        declaration.owned_inputs.push(OwnedInput {
            path: PROBE.into(),
            kind: InputKind::Member,
        });
        declaration
    }
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }

    fn validate_runner_inputs(&self, profile: LaunchProfile) -> Result<()> {
        ensure!(
            profile == LaunchProfile::FaultScenario,
            "Trino query tool requires the ordinary fault-scenario launch profile"
        );
        Ok(())
    }
    fn bind_run_inputs(
        &self,
        _: &mut dyn FnMut(&str) -> Result<(String, String)>,
    ) -> Result<Value> {
        // Same versioned receipt and executable as trino_query.bound_tool.
        use sha2::{Digest, Sha256};
        let receipt: Value = serde_json::from_slice(&fs::read(receipt()?)?)?;
        ensure!(receipt["schema"] == 1, "unsupported program receipt schema");
        let path = PathBuf::from(
            receipt["programs"]["novarocks-trino-query"]["path"]
                .as_str()
                .context("missing novarocks-trino-query path")?,
        );
        ensure!(
            path.is_absolute() && path.is_file(),
            "invalid novarocks-trino-query path"
        );
        let path = path.canonicalize()?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            ensure!(
                path.metadata()?.permissions().mode() & 0o111 != 0,
                "novarocks-trino-query is not executable"
            );
        }
        let mut hash = Sha256::new();
        std::io::copy(&mut fs::File::open(&path)?, &mut hash)?;
        Ok(json!({"query_tool":{"path":path, "sha256":format!("{:x}", hash.finalize())}}))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == WORKERS,
            "Trino query tool requires 1FE+3BE"
        );
        let epoch = Instant::now();
        super::result_delivery_support::await_idle(context, "trino", "query-tool-before", epoch)?;
        let root = context.scenario_root().join("query-tool-probe");
        let outcome = (|| -> Result<_> {
            let outcome = invoke(context, &root)?;
            let result = (|| -> Result<()> {
                ensure!(
                    outcome.group_exit_observed(),
                    "query tool payload group has not actually exited"
                );
                ensure!(
                    !outcome.timed_out && outcome.failures.is_empty(),
                    "query tool lifecycle failed: {:?}",
                    outcome.failures
                );
                ensure!(
                    outcome.output.status.success(),
                    "query tool probe exited {:?}; retained at {}",
                    outcome.output.status.code(),
                    root.display()
                );
                let report: Value = serde_json::from_slice(&fs::read(root.join("result.json"))?)?;
                ensure!(
                    report["status"] == "PASS",
                    "query tool probe did not record PASS: {report}"
                );
                Ok(())
            })();
            result?;
            Ok(outcome)
        })();
        // A failed external client does not replace the original
        // convergence oracle or skip actual role cleanup by the runner.
        let convergence =
            super::result_delivery_support::await_idle(context, "trino", "query-tool-after", epoch);
        let outcome = match (outcome, convergence) {
            (Ok(outcome), Ok(())) => outcome,
            (Err(primary), Err(cleanup)) => {
                anyhow::bail!("{primary:#}; convergence: {cleanup:#}");
            }
            (Err(error), _) | (_, Err(error)) => return Err(error),
        };
        outcome.release_diagnostics()?;
        context.action("receipt-bound plan helpers and Trino query tool verified finite tableless EXPLAIN, integer5050 and complete4MiB text on 1FE+3BE; external StarRocks comparison NOT_RUN");
        Ok(())
    }
}
fn receipt() -> Result<PathBuf> {
    let path = PathBuf::from(TOOL_RECEIPT.read()?);
    let path = path
        .canonicalize()
        .context("resolve original tool receipt")?;
    ensure!(path.is_file(), "tool receipt must be a regular file");
    Ok(path)
}
#[cfg(unix)]
fn invoke(
    context: &ScenarioContext,
    root: &std::path::Path,
) -> Result<novarocks_test_support::CapturedCommandOutcome> {
    use novarocks_test_support::{ManagedCommand, capture_command_until};
    use std::{fs::OpenOptions, os::unix::fs::OpenOptionsExt};
    let repository = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()?;
    let program = repository.join(PROBE);
    let directory = context.scenario_root().join("query-tool-command");
    fs::create_dir(&directory)?;
    // Capture wall time before reading remaining monotonic time so conversion
    // rounds conservatively. The original ManagedCommand deadline stays final.
    let wall = SystemTime::now().duration_since(UNIX_EPOCH)?;
    let remaining = context.remaining("run original query tool probe")?;
    let deadline_unix_ms = wall
        .checked_add(remaining)
        .context("query tool wall deadline overflow")?
        .as_millis();
    let arguments = vec![
        program.display().to_string(),
        "--host".into(),
        "127.0.0.1".into(),
        "--port".into(),
        context.trino_port().to_string(),
        "--user".into(),
        context.sql_user().into(),
        "--receipt".into(),
        receipt()?.display().to_string(),
        "--deadline-unix-ms".into(),
        deadline_unix_ms.to_string(),
        "--output".into(),
        root.display().to_string(),
    ];
    fs::write(
        directory.join("command.json"),
        serde_json::to_vec_pretty(
            &json!({"program":"python3","arguments":arguments,"deadline_unix_ms":deadline_unix_ms}),
        )?,
    )?;
    let mut command = ManagedCommand::new("python3");
    command
        .args(&arguments)
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .observe_group_exit_until(context.deadline());
    let outcome = capture_command_until(
        command,
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(directory.join("stdout.log"))?,
        OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(directory.join("stderr.log"))?,
        context.deadline(),
    )?;
    // Retain the original monitor record before ordinary diagnostic release.
    // Pending may contain private inherited inputs, so keep this copy private.
    let mut original = fs::File::open(outcome.diagnostic_root().join("record.jsonl"))?;
    let mut retained = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(directory.join("monitor-original.jsonl"))?;
    std::io::copy(&mut original, &mut retained)?;
    fs::write(
        directory.join("exit.json"),
        serde_json::to_vec_pretty(
            &json!({"exit":outcome.output.status.code(),"timed_out":outcome.timed_out,"failures":outcome.failures,"group_exit_observed":outcome.group_exit_observed()}),
        )?,
    )?;
    Ok(outcome)
}
#[cfg(not(unix))]
fn invoke(
    _: &ScenarioContext,
    _: &std::path::Path,
) -> Result<novarocks_test_support::CapturedCommandOutcome> {
    anyhow::bail!("Trino query tool process ownership requires Unix")
}
