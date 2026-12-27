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

//! Per-scenario inputs for both the original cluster and replacement roles.
use super::super::mv_uea7::ManagedMvRestFixture;
use crate::scenario::{ScenarioContext, ScenarioLaunchConfig};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    CrossProcessCluster, PrimaryFixture, RpcTrustFixture, role_template_digest,
};
use novarocks_test_support::{ManagedCommand, capture_command_until};
use serde_json::json;
use std::{
    fs,
    path::{Path, PathBuf},
    time::Instant,
};

pub(super) const TEMPLATE: &str = "docs/guides/zh/user-guide/security/security-example";
pub(super) fn template() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(TEMPLATE)
}

pub(super) struct Deployment {
    pub root: PathBuf,
    pub private: PathBuf,
    pub rest: ManagedMvRestFixture,
}

impl Deployment {
    pub fn prepare(&self, deadline: Instant) -> Result<()> {
        let lake = self.rest.rest_fixture()?;
        let ep = lake.endpoints();
        let identity = lake.static_s3_identity();
        fs::write(
            self.private.join("fixture.json"),
            serde_json::to_vec(&json!({
                "network":format!("{}_iceberg_net",ep.compose_project),
                "warehouse":ep.rest_mv_warehouse,"rest":self.rest.rest_uri(),
                "s3":self.rest.object_store_endpoint()?,"access":identity.access_key_id,
                "secret":identity.secret_access_key,
                "template":template().canonicalize()?,
            }))?,
        )?;
        fs::write(
            self.root.join("deployment.json"),
            serde_json::to_vec_pretty(&json!({
                "template":TEMPLATE, "sha256":role_template_digest(&template())?,
                "storage":lake.runtime_identity()?, "probe":"monitor", "credentials":"per-run private files",
            }))?,
        )?;
        self.invoke("prepare.py", &[], deadline)
    }

    pub fn launch(&self) -> Result<ScenarioLaunchConfig> {
        let mut cfg = ScenarioLaunchConfig {
            role_template_dir: Some(template().canonicalize()?),
            rpc_trust_fixture: RpcTrustFixture::automatic_encoded_ip().with_primary(
                PrimaryFixture::PasswordHttps {
                    user: "monitor".into(),
                    password_file: self.private.join("monitor.password"),
                    dual: false,
                },
            ),
            ..Default::default()
        };
        let lake = self.rest.rest_fixture()?;
        let identity = lake.static_s3_identity();
        for env in [&mut cfg.child_environment.fe, &mut cfg.child_environment.be] {
            for (key, name) in [
                ("NR_PUBLIC_PEM", "server.pem"),
                ("NR_PASSWORDS", "passwords"),
                ("NR_GROUPS", "groups"),
                ("NR_SYSTEM_RULES", "system.json"),
                ("NR_LAKE_RULES", "lake.json"),
            ] {
                env.insert(key.into(), self.private.join(name).display().to_string());
            }
            env.insert("NR_REST_URI".into(), self.rest.rest_uri().into());
            env.insert(
                "NR_WAREHOUSE".into(),
                lake.endpoints().rest_mv_warehouse.clone(),
            );
            env.insert(
                "NR_S3_ENDPOINT".into(),
                self.rest.object_store_endpoint()?.into(),
            );
            env.insert("NR_S3_KEY".into(), identity.access_key_id.clone());
            env.insert("NR_S3_SECRET".into(), identity.secret_access_key.clone());
        }
        Ok(cfg)
    }

    pub fn record(&self, cluster: &mut CrossProcessCluster, stage: &str) -> Result<()> {
        let roles = cluster.recheck_live_process_launch_identities()?;
        ensure!(roles.len() == 4, "expected one FE and three workers");
        fs::write(
            self.root.join(format!("{stage}-roles.json")),
            serde_json::to_vec_pretty(&roles)?,
        )?;
        fs::write(
            self.root.join(format!("{stage}-config.json")),
            cluster.effective_launch_config_evidence().artifact_bytes(),
        )?;
        fs::write(
            self.private.join(format!("{stage}-root.der")),
            cluster.automatic_http_root()?,
        )?;
        Ok(())
    }

    pub fn bind(&self, cx: &mut ScenarioContext) -> Result<()> {
        fs::write(
            self.private.join("reference.json"),
            serde_json::to_vec(cx.reference())?,
        )?;
        fs::write(
            self.private.join("binary"),
            cx.primary_binary().as_os_str().as_encoded_bytes(),
        )?;
        self.record(cx.handle(), "primary")
    }

    pub fn invoke(&self, script: &str, args: &[&str], deadline: Instant) -> Result<()> {
        let mut cmd = ManagedCommand::new("python3");
        cmd.arg("-B")
            .arg(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("src/scenarios/auth_g5")
                    .join(script),
            )
            .arg(&self.private)
            .arg(&self.root);
        for arg in args {
            cmd.arg(*arg);
        }
        cmd.observe_group_exit_until(deadline);
        let run =
            capture_command_until(cmd, tempfile::tempfile()?, tempfile::tempfile()?, deadline)?;
        let ok = run.group_exit_observed()
            && !run.timed_out
            && run.failures.is_empty()
            && run.output.status.success();
        let exit = run.output.status.code();
        let timed_out = run.timed_out;
        let stage = args.first().copied().unwrap_or("prepare");
        run.release_diagnostics()
            .context("release protected deployment client")?;
        ensure!(
            ok,
            "protected deployment check failed in {script} at {stage} (exit={exit:?}, timed_out={timed_out})"
        );
        Ok(())
    }
}
