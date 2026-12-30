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

//! Register an isolated bridge and its one labelled container before creation.
//! As with role-health probes, keep the work deadline separate from cleanup.
use crate::scenario::ScenarioContext;
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::resource_registration::{Registration, register};
use novarocks_test_support::{ManagedCommand, capture_command_until};
use serde_json::json;
use std::{
    fs,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use uuid::Uuid;

pub(super) struct Container {
    name: String,
    root: PathBuf,
    registration: Option<Registration>,
}

impl Container {
    pub(super) fn start(root: &Path, args: &[&str], deadline: Instant) -> Result<(Self, String)> {
        let name = format!("nr-auth-{}", Uuid::now_v7().simple());
        let label = format!("org.novarocks.auth-source={name}");
        let registration = register(root, "auth-source", &name, &label)?;
        let fixture = Self {
            name,
            root: root.to_owned(),
            registration: Some(registration),
        };
        fixture.command(
            &["network", "create", "--label", &label, &fixture.name],
            deadline,
        )?;
        let mut command = vec![
            "run",
            "--pull=never",
            "--network",
            &fixture.name,
            "--name",
            &fixture.name,
            "--label",
            &label,
        ];
        command.extend_from_slice(args);
        let result = fixture.command(&command, deadline)?;
        Ok((fixture, result))
    }

    pub(super) fn command(&self, args: &[&str], deadline: Instant) -> Result<String> {
        let end = deadline + Duration::from_secs(20);
        let mut command = ManagedCommand::new("docker");
        command
            .args(args)
            .terminate_at(deadline, end)
            .observe_group_exit_until(end);
        let run =
            capture_command_until(command, tempfile::tempfile()?, tempfile::tempfile()?, end)?;
        let receipt = self
            .root
            .join(format!("{}-{}.json", self.name, Uuid::now_v7().simple()));
        fs::write(
            &receipt,
            serde_json::to_vec(&json!({
                "docker":args,"exit":run.output.status.code(),
                "timed_out":run.timed_out,"group_exit_observed":run.group_exit_observed(),
            }))?,
        )?;
        ensure!(
            run.group_exit_observed()
                && run.failures.is_empty()
                && !run.timed_out
                && run.output.status.success(),
            "Docker fixture command failed, see {}",
            receipt.display()
        );
        run.release_diagnostics()?;
        Ok(String::from_utf8(run.output.stdout)?.trim().to_owned())
    }

    fn remove(&self, kind: &str) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(30);
        let selector = format!("label=org.novarocks.auth-source={}", self.name);
        let mut args = vec![kind, "ls", "--no-trunc", "-q", "--filter", &selector];
        let mut remove = vec![kind, "rm"];
        if kind == "container" {
            args.push("-a");
            remove.extend(["-f", "-v"]);
        }
        let id = self.command(&args, deadline)?;
        if !id.is_empty() {
            ensure!(
                id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit()),
                "Ambiguous Docker fixture identity"
            );
            remove.push(&id);
            self.command(&remove, deadline)?;
        }
        ensure!(
            self.command(&args, deadline)?.is_empty(),
            "Docker fixture still exists after cleanup"
        );
        Ok(())
    }
    pub(super) fn close(&mut self) -> Result<()> {
        let Some(mut registration) = self.registration.take() else {
            return Ok(());
        };
        let result = self.remove("container").and(self.remove("network"));
        registration.settle(&result)?;
        result
    }
}
impl Drop for Container {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

/// Run one query with a source and tags through the driver on plain HTTP.
pub(crate) fn submit_labelled(
    cx: &ScenarioContext,
    user: &str,
    source: &str,
    tags: &str,
    deadline: Instant,
) -> Result<String> {
    let references = cx.reference();
    let image = references
        .trino_image
        .as_ref()
        .context("Missing JDBC client image")?;
    let driver = references
        .trino_jdbc_driver
        .as_ref()
        .context("Missing JDBC driver")?;
    let java =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/scenarios/web_ui/LabelledQuery.java");
    let mount = |src: &Path, dst: &str| {
        format!("type=bind,src={},dst=/probe/{dst},readonly", src.display())
    };
    let program = mount(&java, "LabelledQuery.java");
    let jar = mount(&driver.path, "driver.jar");
    let address = format!("coordinator.test:{}", cx.fe_http_port());
    let args = [
        "--add-host",
        "coordinator.test:host-gateway",
        "--mount",
        &program,
        "--mount",
        &jar,
        "--entrypoint",
        "java",
        image.bound_id()?,
        "--class-path",
        "/probe/driver.jar",
        "/probe/LabelledQuery.java",
        &address,
        user,
        source,
        tags,
    ];
    let (mut container, output) = Container::start(cx.scenario_root(), &args, deadline)?;
    container.close()?;
    Ok(output
        .strip_prefix("QUERY ")
        .context("The labelled query returned no ID")?
        .to_owned())
}

pub(crate) fn jdbc(
    cx: &ScenarioContext,
    dir: &Path,
    user: &str,
    credential: &str,
    expected_user: &str,
    outcome: &str,
    deadline: Instant,
) -> Result<()> {
    ensure!(matches!(credential, "token" | "password" | "none"));
    ensure!(matches!(outcome, "success" | "validation" | "statement"));
    let image = cx
        .reference()
        .trino_image
        .as_ref()
        .context("Missing JDBC client image")?;
    ensure!(image.version == "484");
    let driver = cx
        .reference()
        .trino_jdbc_driver
        .as_ref()
        .context("Missing JDBC driver")?;
    let java =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/scenarios/auth_g1/IdentityProbe.java");
    let mount = |src: &Path, dst: &str| {
        format!("type=bind,src={},dst=/probe/{dst},readonly", src.display())
    };
    let source = mount(&java, "IdentityProbe.java");
    let jar = mount(&driver.path, "driver.jar");
    let ca = mount(&dir.join("ca.pem"), "ca.pem");
    let auth = mount(&dir.join(credential), credential);
    let uid = fs::metadata(dir)
        .map(|m| std::os::unix::fs::MetadataExt::uid(&m))?
        .to_string();
    let mut args = vec![
        "--add-host",
        "auth.test:host-gateway",
        "--user",
        &uid,
        "--mount",
        &source,
        "--mount",
        &jar,
        "--mount",
        &ca,
    ];
    if credential != "none" {
        args.extend(["--mount", &auth]);
    }
    let url = format!("https://auth.test:{}", cx.trino_port());
    let query = "SELECT current_user, sequential_number, rpad('', 65536, 'x') FROM TABLE(sequence(1, 64)) ORDER BY sequential_number";
    args.extend([
        "--entrypoint",
        "java",
        image.bound_id()?,
        "--class-path",
        "/probe/driver.jar",
        "/probe/IdentityProbe.java",
        &url,
        user,
        credential,
        "true",
        query,
        "64",
        expected_user,
        outcome,
    ]);
    let (mut container, output) = Container::start(cx.scenario_root(), &args, deadline)?;
    container.close()?;
    let expected = if outcome == "success" {
        format!("JDBC_OK user={expected_user} rows=64 validate=true")
    } else {
        format!("JDBC_REJECTED {outcome}")
    };
    ensure!(
        output == expected,
        "JDBC probe returned an unexpected result"
    );
    Ok(())
}
