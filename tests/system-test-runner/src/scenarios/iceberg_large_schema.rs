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

//! SQL statements with large Iceberg field documentation. A private Spark client
//! creates both tables and reads the committed row through Iceberg's Java API.

use super::connector::{await_resource_convergence, require_three_backends, resource_baseline};
use super::iceberg_delete_applicability::{CATALOG, delete_launch_config, with_cleanup};
use super::mv_uea7::require_preconfigured_catalog;
use crate::actors::sql::{SqlSession, StatementFailure, expect_update_count, single_integer};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    RoleFile, RoleTarget, isolated_iceberg_rest::IsolatedIcebergRestFixture,
};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use novarocks_test_support::{ManagedCommand, capture_command_until};
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};

const LIMIT: &str = "novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes";
const DEFAULT: u64 = 64 << 20;
// Selecting the documented column repeats the field in the plan and produces
// an ordinary Apply request of approximately 136 MiB.
const EXPANDED: u64 = 192 << 20;
const SEED: &str = "tests/sql/fixtures/iceberg-large-schema/seed.scala";
const READBACK: &str = "tests/sql/fixtures/iceberg-large-schema/readback.scala";
const SPARK: &str = "docker/iceberg-rest/spark-shell.sh";

#[derive(Default)]
pub(super) struct LargeSchemaStatements {
    fixture: Mutex<Option<IsolatedIcebergRestFixture>>,
}

impl Scenario for LargeSchemaStatements {
    fn name(&self) -> &'static str {
        "connector/iceberg-large-schema-statements"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "iceberg.dml",
            secondary: &["iceberg.read"],
        }
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PrivateRestWithSpark)
            .with_environment(super::declarations::DOCKER_ENVIRONMENT)
            .with_workers(3)
            .with_heavy(super::declarations::PRIVATE_REST_SPARK)
            .with_observation(ScenarioObservation::DuringExecution("Verify the append with Java Iceberg and compare the same SQL projection under two request limits"));
        for path in [
            SEED,
            READBACK,
            SPARK,
            "tests/system-test-runner/src/scenarios/iceberg_delete_applicability.rs",
        ] {
            declaration.owned_inputs.push(OwnedInput {
                path: path.into(),
                kind: InputKind::Container,
            });
        }
        declaration
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("large schema fixture lock poisoned"))?;
        ensure!(slot.is_none(), "large schema fixture already running");
        let rest = slot.insert(IsolatedIcebergRestFixture::start_with_spark_until(
            root, deadline,
        )?);
        fs::write(
            root.join("large-schema-runtime.json"),
            serde_json::to_vec_pretty(&rest.runtime_identity()?)?,
        )?;
        delete_launch_config(root, rest, false, &rest.endpoints().minio_endpoint)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let root = context.scenario_root().to_path_buf();
        let deadline = context.deadline();
        let slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("large schema fixture lock poisoned"))?;
        let rest = slot.as_ref().context("missing large schema fixture")?;
        check_limits(
            context.effective_launch_config_evidence().artifact_bytes(),
            DEFAULT,
        )?;
        let sink = spark(rest, &root, SEED, "LARGE_SCHEMA_READY", deadline)?;
        let mut sql = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        require_preconfigured_catalog(&mut sql, CATALOG, deadline)?;
        let baseline = resource_baseline(context)?;
        let insert = sql.execute(format!(
            "INSERT INTO {CATALOG}.large_schema.sink VALUES (37, 41)"
        ))?;
        expect_update_count(&insert, 1)?;
        let observed = spark(rest, &root, READBACK, "LARGE_SCHEMA_READBACK", deadline)?;
        ensure!(
            sink == observed,
            "readback resolved a different Iceberg table"
        );

        let narrow = format!("SELECT v FROM {CATALOG}.large_schema.source_rows");
        let wide = format!("SELECT w FROM {CATALOG}.large_schema.source_rows");
        ensure!(
            single_integer(&sql.execute(&narrow)?)? == 37,
            "unexpected narrow projection"
        );
        let refusal = sql
            .execute(&wide)
            .err()
            .context("the wide projection must exceed the ordinary request limit")?;
        let StatementFailure::Trino(error) = refusal else {
            anyhow::bail!("expected a terminal SQL capacity error, got {refusal}");
        };
        ensure!(
            error.error_name == "GENERIC_INSUFFICIENT_RESOURCES"
                && error
                    .message
                    .contains("coordinator task protocol capacity bound was exceeded"),
            "unexpected refusal of the wide projection: {error:?}"
        );
        await_resource_convergence(context, &baseline, "large schema statements")?;

        let peer_root = root.join("expanded-catalog");
        fs::create_dir_all(&peer_root)?;
        let mut config =
            delete_launch_config(&peer_root, rest, false, &rest.endpoints().minio_endpoint)?;
        for role in [RoleTarget::Fe, RoleTarget::AllBe] {
            config
                .config_overlay
                .set(role, RoleFile::Sidecar, LIMIT, EXPANDED.to_string());
        }
        let mut peer = context.launch_peer_cluster("expanded", config)?;
        let outcome = (|| -> Result<()> {
            check_limits(
                peer.effective_launch_config_evidence().artifact_bytes(),
                EXPANDED,
            )?;
            let mut sql = SqlSession::new(peer.sql_user(), peer.runtime().fe_trino_port, deadline)?;
            require_preconfigured_catalog(&mut sql, CATALOG, deadline)?;
            let cell = single_integer(&sql.execute(&wide)?)?;
            ensure!(cell == 41, "unexpected expanded projection");
            fs::write(
                root.join("large-schema-statements.json"),
                serde_json::to_vec_pretty(&json!({
                    "sink_uuid": sink, "written_rows": insert.update_count, "narrow": narrow, "wide":wide,
                    "default_request_limit": DEFAULT, "default_error":error.error_name, "detail":error.message,
                    "expanded_request_limit": EXPANDED, "wide_value":cell
                }))?,
            )?;
            Ok(())
        })();
        with_cleanup(outcome, peer.shutdown())
    }

    fn teardown(&self) -> Result<()> {
        if let Some(mut rest) = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("large schema fixture lock poisoned"))?
            .take()
        {
            rest.shutdown()?;
        }
        Ok(())
    }
}

fn check_limits(bytes: &[u8], expected: u64) -> Result<()> {
    let config: Value = serde_json::from_slice(bytes)?;
    let roles = config["semantics"]["roles"]
        .as_array()
        .context("missing effective roles")?;
    ensure!(
        roles.len() == 4,
        "expected one coordinator and three workers"
    );
    for role in roles {
        ensure!(
            crate::scenario::effective_unsigned(role, LIMIT)? == expected,
            "unexpected ordinary request limit"
        );
    }
    Ok(())
}

fn spark(
    rest: &IsolatedIcebergRestFixture,
    root: &Path,
    script: &str,
    marker: &str,
    deadline: Instant,
) -> Result<String> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut command = ManagedCommand::new(repo.join(SPARK));
    command
        .arg(repo.join(script))
        .env("NOVA_ENV_REST_ENV_FILE", rest.runtime_env_file()?)
        .env("NOVAROCKS_WORKSPACE_ROOT", rest.workspace_root())
        .env_remove("NOVAROCKS_SPARK_EXTRA_DEFAULTS")
        .terminate_at(deadline, deadline + Duration::from_secs(20));
    let log = |suffix: &str| {
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(root.join(format!("{marker}.{suffix}")))
    };
    let outcome = capture_command_until(command, log("stdout")?, log("stderr")?, deadline)?;
    let stdout = String::from_utf8_lossy(&outcome.output.stdout);
    ensure!(
        outcome.output.status.success()
            && !outcome.timed_out
            && outcome.group_exit_observed()
            && outcome.failures.is_empty()
            && stdout.lines().filter(|line| line.trim() == marker).count() == 1,
        "Spark could not verify {script}, see {}",
        root.display()
    );
    let mut ids = stdout
        .lines()
        .filter_map(|line| line.trim().strip_prefix("SINK_ID "));
    let id = ids
        .next()
        .context("missing sink table identity")?
        .to_owned();
    ensure!(
        !id.is_empty() && ids.next().is_none(),
        "ambiguous sink identity"
    );
    outcome.release_diagnostics()?;
    Ok(id)
}
