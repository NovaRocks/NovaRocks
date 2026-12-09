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

use crate::scenario::ScenarioContext;
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::fixture_run::{RUN_CONTEXT_ENV, RUN_STORAGE_ENV, RunBudget};
use novarocks_cluster_harness::isolated_iceberg_rest::IsolatedIcebergRestFixture;
use novarocks_cluster_harness::reference_inputs::TrinoImageRef;
use novarocks_cluster_harness::resource_registration::{Registration, register};
use novarocks_test_support::{ManagedCommand, capture_command_until};
use serde_json::json;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use super::super::iceberg_delete_applicability::{CATALOG, with_cleanup};

/// Validate fixed native tool paths without starting the writer or its runtime.
pub(super) fn check_writer_commands() -> Result<()> {
    let search_path = std::env::var_os("PATH").context("manifest reference needs PATH")?;
    let directories = std::env::split_paths(&search_path).collect::<Vec<_>>();
    let search = |command: &str| {
        directories
            .iter()
            .any(|base| executable(&base.join(command)))
    };
    for command in ["python3", "mvn"] {
        ensure!(
            search(command),
            "manifest reference needs {command} on PATH"
        );
    }
    let java = std::env::var_os("JAVA_HOME").filter(|home| !home.is_empty());
    ensure!(
        match java {
            Some(home) => executable(&Path::new(&home).join("bin/java")),
            None => search("java"),
        },
        "manifest reference needs Java on PATH or under JAVA_HOME/bin"
    );
    Ok(())
}

fn executable(path: &Path) -> bool {
    let Ok(metadata) = fs::metadata(path) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

pub(super) struct ReferenceRun {
    publication: PathBuf,
    root: PathBuf,
    budget: RunBudget,
    name: String,
    namespace: String,
    image: TrinoImageRef,
    registration: Registration,
}

impl ReferenceRun {
    pub(super) fn register(
        scenario: &Path,
        rest: &IsolatedIcebergRestFixture,
        budget: &RunBudget,
        image: &TrinoImageRef,
    ) -> Result<Self> {
        budget.check_work()?;
        ensure!(
            image.version == "484",
            "manifest pruning requires Trino 484"
        );
        let root = scenario.join("reference");
        fs::create_dir(&root)?;
        let namespace = budget.identity().resource_name("mp")?;
        let name = format!("nr-{namespace}");
        let registration = register(
            scenario,
            "iceberg-manifest-reference",
            &name,
            "Trino 484 private container; actual image and container ID recorded in reference",
        )?;
        Ok(Self {
            publication: rest.runtime_env_file()?,
            root,
            budget: budget.clone(),
            name,
            namespace,
            image: image.clone(),
            registration,
        })
    }

    pub(super) fn run(&self, context: &ScenarioContext) -> Result<()> {
        self.invoke(
            "run",
            &format!("http://127.0.0.1:{}", context.trino_port()),
            context.sql_user(),
            self.budget.work_deadline().min(context.deadline()),
        )
    }

    pub(super) fn cleanup(mut self) -> Result<()> {
        let cleaned = self.invoke(
            "cleanup",
            "http://127.0.0.1:1",
            "unused",
            self.budget.deadline(),
        );
        let settled = self.registration.settle(&cleaned);
        with_cleanup(cleaned, settled)
    }

    fn invoke(&self, mode: &str, nova: &str, user: &str, work: Instant) -> Result<()> {
        let complete = self.budget.deadline();
        let repository = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .canonicalize()?;
        let script = repository.join("tests/sql/fixtures/iceberg-manifest-pruning/reference.py");
        let mut command = ManagedCommand::new("python3");
        command
            .arg(&script)
            .arg(mode)
            .arg("--env-file")
            .arg(&self.publication)
            .arg("--output")
            .arg(&self.root)
            .args([
                "--image",
                &self.image.image_id,
                "--name",
                &self.name,
                "--namespace",
                &self.namespace,
                "--user",
                user,
                "--nova",
                nova,
                "--nova-catalog",
                CATALOG,
                "--work-deadline-ms",
                &unix_millis(work)?.to_string(),
                "--complete-deadline-ms",
                &self.budget.context().deadline_unix_ms.to_string(),
            ])
            .env_remove(RUN_CONTEXT_ENV)
            .env_remove(RUN_STORAGE_ENV)
            .env_remove("NOVA_FIXTURE_CLEANUP_MODE")
            .observe_group_exit_until(complete);
        if mode != "cleanup" {
            command.terminate_at(work, complete);
        }
        let diagnostics = self.root.join(format!("{mode}-command"));
        fs::create_dir(&diagnostics)?;
        fs::write(
            diagnostics.join("input.json"),
            serde_json::to_vec_pretty(&json!({
                "script": script, "mode": mode, "private_publication": self.publication,
                "image": self.image, "original_fixture_run": self.budget.context(),
            }))?,
        )?;
        let outcome = capture_command_until(
            command,
            File::create(diagnostics.join("stdout"))?,
            File::create(diagnostics.join("stderr"))?,
            complete,
        )
        .with_context(|| format!("monitor {mode} for Trino manifest-pruning comparison"))?;
        fs::write(
            diagnostics.join("exit.json"),
            serde_json::to_vec_pretty(&json!({
                "exit": outcome.output.status.code(),
                "timed_out": outcome.timed_out,
                "group_exit_observed": outcome.group_exit_observed(),
                "failures": outcome.failures,
            }))?,
        )?;
        ensure!(
            outcome.output.status.success()
                && !outcome.timed_out
                && outcome.group_exit_observed()
                && outcome.failures.is_empty(),
            "manifest pruning reference {mode} failed; diagnostics={}",
            outcome.diagnostic_root().display()
        );
        outcome.release_diagnostics()?;
        Ok(())
    }
}

fn unix_millis(deadline: Instant) -> Result<u64> {
    let until = deadline.saturating_duration_since(Instant::now());
    let value = SystemTime::now().duration_since(UNIX_EPOCH)? + until.max(Duration::from_millis(1));
    Ok(value.as_millis().try_into()?)
}
