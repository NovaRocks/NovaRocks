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

//! The scenario owns the provider, private files, reference clients and lake.
use crate::{
    scenario::{ScenarioContext, ScenarioLaunchConfig},
    scenarios::mv_uea7::ManagedMvRestFixture,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    CrossProcessCluster, PrimaryFixture, RoleFile, RoleTarget, RpcTrustFixture, TestClusterOwner,
    resource_registration::{Registration, register},
};
use novarocks_test_support::{ManagedCommand, ManagedProcess, ReadyMarker, capture_command_until};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tempfile::TempDir;

pub(super) struct Fixture {
    root: PathBuf,
    registration: Registration,
    files: Option<TempDir>,
    lake: Option<ManagedMvRestFixture>,
    provider: Option<ManagedProcess>,
}

impl Fixture {
    pub(super) fn register(root: &Path, member: &str) -> Result<Self> {
        Ok(Self {
            root: root.canonicalize()?,
            registration: register(
                root,
                "oauth",
                member,
                "Ephemeral OAuth provider, isolated Iceberg catalog and Trino clients",
            )?,
            files: None,
            lake: None,
            provider: None,
        })
    }

    pub(super) fn gateway_root(&self) -> &Path {
        &self.root
    }

    fn dir(&self) -> Result<PathBuf> {
        self.files
            .as_ref()
            .context("missing OAuth private directory")?
            .path()
            .canonicalize()
            .context("locate OAuth private directory")
    }

    fn command(&self, script: &str) -> Result<ManagedCommand> {
        let mut command = ManagedCommand::new("python3");
        command
            .arg("-B")
            .arg(
                Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("src/scenarios/oauth")
                    .join(script),
            )
            .arg(self.dir()?)
            .arg(&self.root);
        Ok(command)
    }

    pub(super) fn start(&mut self, deadline: Instant) -> Result<()> {
        self.files = Some(tempfile::tempdir()?);
        let dir = self.dir()?;
        let lake = self
            .lake
            .insert(ManagedMvRestFixture::start_unbound(&self.root, deadline)?);
        let rest = lake.rest_fixture()?;
        let endpoints = rest.endpoints();
        let identity = rest.static_s3_identity();
        fs::write(
            dir.join("lake.json"),
            serde_json::to_vec(&json!({
                "network":format!("{}_iceberg_net",endpoints.compose_project),
                "warehouse":endpoints.rest_mv_warehouse,
                "access":identity.access_key_id,"secret":identity.secret_access_key,
            }))?,
        )?;
        self.provider = Some(ManagedProcess::spawn(
            "OAuth provider".into(),
            self.command("idp.py")?,
            ReadyMarker::StdoutContains("OAUTH_READY".into()),
            deadline.saturating_duration_since(Instant::now()),
            self.root.join("idp.log"),
        )?);
        Ok(())
    }

    pub(super) fn invoke(
        &self,
        action: &str,
        phase: &str,
        port: u16,
        deadline: Instant,
    ) -> Result<()> {
        let script = if phase.starts_with("ui-oauth-edge") {
            "migration_edge_ui.py"
        } else if phase.starts_with("gateway-") {
            "gateway_cutover.py"
        } else {
            "clients.py"
        };
        let mut command = self.command(script)?;
        command.arg(action).arg(phase).arg(port.to_string());
        command.observe_group_exit_until(deadline);
        let run = capture_command_until(
            command,
            tempfile::tempfile()?,
            tempfile::tempfile()?,
            deadline,
        )?;
        let ok = run.group_exit_observed()
            && run.failures.is_empty()
            && !run.timed_out
            && run.output.status.success();
        run.release_diagnostics()?;
        ensure!(ok, "OAuth {action} failed, see oauth-{phase}.json");
        Ok(())
    }

    pub(super) fn launch(&self, phase: &str, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        self.launch_for(
            phase,
            deadline,
            self.lake.as_ref().context("missing OAuth lake")?,
        )
    }

    pub(super) fn launch_for(
        &self,
        phase: &str,
        deadline: Instant,
        lake: &ManagedMvRestFixture,
    ) -> Result<ScenarioLaunchConfig> {
        let dir = self.dir()?;
        self.invoke("configure", phase, 0, deadline)?;
        let properties: BTreeMap<String, String> =
            serde_json::from_slice(&fs::read(dir.join("properties.json"))?)?;
        let mut cfg = lake.static_launch_at(&dir.join(phase), "lake", lake.rest_uri())?;
        let dual = phase.starts_with("ui-");
        cfg.rpc_trust_fixture =
            RpcTrustFixture::automatic_encoded_ip().with_primary(PrimaryFixture::BearerHttps {
                token_file: dir.join(if phase == "local-rotated" {
                    "monitor-at.jwt"
                } else {
                    "monitor.jwt"
                }),
                dual,
            });
        let password_only = phase == "ui-jwt-only" || phase.starts_with("ui-oauth-only");
        if password_only {
            cfg.rpc_trust_fixture = RpcTrustFixture::automatic_encoded_ip().with_primary(
                PrimaryFixture::PasswordHttps {
                    user: "alice".into(),
                    password_file: dir.join("password"),
                    dual,
                },
            );
        }
        let path = |name: &str| dir.join(name).display().to_string();
        let overlay = &mut cfg.config_overlay;
        for role in [RoleTarget::Fe, RoleTarget::AllBe] {
            for (key, value) in [
                ("http-server.https.enabled", "true"),
                (
                    "http-server.http.enabled",
                    if dual { "true" } else { "false" },
                ),
                ("internal-communication.https.required", "true"),
                (
                    "http-server.authentication.allow-insecure-over-http",
                    if password_only { "true" } else { "false" },
                ),
            ] {
                overlay.set(role, RoleFile::Config, key, value);
            }
            overlay.set(
                role,
                RoleFile::Config,
                "access-control.config-files",
                path("access.properties"),
            );
            overlay.set(role, RoleFile::GroupProvider, "group-provider.name", "file");
            overlay.set(
                role,
                RoleFile::GroupProvider,
                "file.group-file",
                path("groups"),
            );
        }
        if dual {
            overlay.set(
                RoleTarget::Fe,
                RoleFile::GroupProvider,
                "file.refresh-period",
                "1s",
            );
        }
        if password_only {
            overlay.set(
                RoleTarget::AllBe,
                RoleFile::Config,
                "http-server.authentication.type",
                "PASSWORD",
            );
            overlay.set(
                RoleTarget::AllBe,
                RoleFile::PasswordAuthenticator,
                "password-authenticator.name",
                "file",
            );
            overlay.set(
                RoleTarget::AllBe,
                RoleFile::PasswordAuthenticator,
                "file.password-file",
                path("passwords"),
            );
        } else {
            // The worker never receives OAuth configuration. Its monitoring credential
            // is an independent JWT validated with a local public key.
            overlay.set(
                RoleTarget::AllBe,
                RoleFile::Config,
                "http-server.authentication.type",
                "JWT",
            );
            overlay.set(
                RoleTarget::AllBe,
                RoleFile::Config,
                "http-server.authentication.jwt.key-file",
                path("monitor.pem"),
            );
        }
        overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "http-server.https.keystore.path",
            path("server.pem"),
        );
        if properties["http-server.authentication.type"].contains("PASSWORD") {
            overlay.set(
                RoleTarget::Fe,
                RoleFile::PasswordAuthenticator,
                "password-authenticator.name",
                "file",
            );
            overlay.set(
                RoleTarget::Fe,
                RoleFile::PasswordAuthenticator,
                "file.password-file",
                path("passwords"),
            );
        }
        for (key, value) in properties {
            overlay.set(RoleTarget::Fe, RoleFile::Config, key, value);
        }
        cfg.child_environment.fe.insert(
            "SQL_OAUTH_CLIENT_SECRET".into(),
            fs::read_to_string(dir.join("server.secret"))?,
        );
        if phase.starts_with("browser-")
            || phase.starts_with("refresh-")
            || phase.starts_with("ui-oauth")
            || phase.starts_with("gateway-")
        {
            cfg.child_environment
                .fe
                .insert("SSL_CERT_FILE".into(), path("ca.pem"));
        }
        Ok(cfg)
    }

    pub(super) fn bind(&self, cx: &ScenarioContext) -> Result<()> {
        fs::write(
            self.dir()?.join("binary"),
            cx.primary_binary().as_os_str().as_encoded_bytes(),
        )?;
        fs::write(
            self.dir()?.join("reference.json"),
            serde_json::to_vec(cx.reference())?,
        )?;
        Ok(())
    }

    pub(super) fn compare_ui(
        &self,
        cluster: &mut CrossProcessCluster,
        plain: &mut CrossProcessCluster,
        deadline: Instant,
    ) -> Result<()> {
        let roles = plain.recheck_live_process_launch_identities()?;
        ensure!(
            roles.len() == 4,
            "expected plain OAuth coordinator and three workers"
        );
        fs::write(
            self.root.join("ui-oauth-plain-roles.json"),
            serde_json::to_vec(&roles)?,
        )?;
        fs::write(
            self.dir()?.join("plain-port"),
            plain.runtime().fe_trino_port.to_string(),
        )?;
        self.invoke("configure", "ui-oauth", 0, deadline)?;
        self.probe("ui-oauth", cluster, deadline)
    }

    pub(super) fn probe(
        &self,
        phase: &str,
        cluster: &mut CrossProcessCluster,
        deadline: Instant,
    ) -> Result<()> {
        let roles = cluster.recheck_live_process_launch_identities()?;
        ensure!(
            roles.len() == 4,
            "expected one coordinator and three workers"
        );
        fs::write(
            self.root.join(format!("{phase}-roles.json")),
            serde_json::to_vec(&roles)?,
        )?;
        if phase.starts_with("ui-") {
            let port = cluster.runtime().fe_http_port;
            ensure!(port != 0, "missing plaintext UI listener");
            fs::write(self.dir()?.join("http-port"), port.to_string())?;
        }
        self.invoke("probe", phase, cluster.runtime().fe_trino_port, deadline)?;
        let dir = self.dir()?;
        let job = fs::read_to_string(dir.join("nightly.secret"))?;
        let server = fs::read_to_string(dir.join("server.secret"))?;
        for log in [
            cluster.fe_log_contents()?,
            cluster.be_log_contents(0)?,
            cluster.be_log_contents(1)?,
            cluster.be_log_contents(2)?,
        ] {
            ensure!(
                !log.contains(&job) && !log.contains(&server),
                "OAuth secret in role logs"
            );
        }
        Ok(())
    }

    pub(super) fn close(mut self, cluster_exited: bool) -> Result<()> {
        let mut errors = vec![];
        if let Some(mut provider) = self.provider.take()
            && let Err(error) = provider
                .interrupt_and_wait(Duration::from_secs(10))
                .and_then(|_| provider.release_diagnostics())
        {
            errors.push(error.to_string());
        }
        if self.files.is_some() {
            if !cluster_exited
                && self
                    .dir()
                    .is_ok_and(|dir| dir.join("reference.json").exists())
            {
                errors.push("OAuth cluster exit not confirmed".into());
            }
            if self
                .dir()
                .is_ok_and(|dir| dir.join("gateway-owner").exists())
                && let Err(error) = self.invoke(
                    "cleanup",
                    "gateway-cleanup",
                    0,
                    Instant::now() + Duration::from_secs(60),
                )
            {
                errors.push(error.to_string());
            }
            if let Err(error) = self.invoke(
                "cleanup",
                "cleanup",
                0,
                Instant::now() + Duration::from_secs(60),
            ) {
                errors.push(error.to_string());
            }
        }
        if let Some(mut lake) = self.lake.take()
            && let Err(error) = lake.shutdown()
        {
            errors.push(error.to_string());
        }
        if let Some(dir) = self.files.take()
            && let Err(error) = dir.close()
        {
            errors.push(error.to_string());
        }
        let result = if errors.is_empty() {
            Ok(())
        } else {
            Err(anyhow::anyhow!("{}", errors.join(", ")))
        };
        self.registration.settle(&result)?;
        result
    }
}
