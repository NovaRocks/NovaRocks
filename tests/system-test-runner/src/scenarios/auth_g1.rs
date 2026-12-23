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

//! Primary-listener contracts exercised against actual FE and BE processes.
use super::{
    declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED},
    role_local_rest_identity::RoleLocalRestIdentity,
    role_startup::RoleRendezvous,
    sql_execution_controls::SelectedStatement,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
        ScenarioLaunchConfig, ScenarioObservation,
    },
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use novarocks_cluster_harness::{
    PrimaryFixture, RoleFile, RoleTarget, RpcTrustFixture,
    reference_inputs::ReferenceInput,
    test_sessions::{ClusterTestSessionPlan, RoleSlot},
};
use novarocks_dev_controls::{
    ROLE_AFTER_ANNOUNCEMENT, ROLE_LIFECYCLE_DOMAIN, session::DomainGrant,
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
use tempfile::TempDir;
pub(super) mod protocol;

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Insecure,
    Direct,
    Proxy,
    Query,
    Connector,
}

const REPLAY_WORKER: usize = 1;

struct G1 {
    mode: Mode,
    files: Mutex<Option<TempDir>>,
    pause: Mutex<Option<RoleRendezvous>>,
    rest: RoleLocalRestIdentity,
    replay: Mutex<Option<SelectedStatement>>,
}

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    [
        Mode::Insecure,
        Mode::Direct,
        Mode::Proxy,
        Mode::Query,
        Mode::Connector,
    ]
    .into_iter()
    .map(|mode| {
        Box::new(G1 {
            mode,
            files: Mutex::default(),
            pause: Mutex::default(),
            rest: Default::default(),
            replay: Mutex::default(),
        }) as Box<dyn Scenario>
    })
    .collect()
}

const HELPER: &str = "tests/system-test-runner/src/scenarios/auth_g1/clients.py";
const JAVA: &str = "tests/system-test-runner/src/scenarios/auth_g1/IdentityProbe.java";
// Match the existing task-creation oversize fixture, on both sides of the RPC.
const REQUEST_BYTES: usize = 8 * 1024 * 1024;

fn helper(
    root: &Path,
    dir: &Path,
    action: &str,
    context: Option<&ScenarioContext>,
    deadline: Instant,
) -> Result<()> {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut command = ManagedCommand::new("python3");
    command
        .arg(repo.join(HELPER))
        .arg(action)
        .arg(dir)
        .arg(root);
    if let Some(cx) = context {
        command.arg(cx.primary_binary());
        let image = cx
            .reference()
            .trino_image
            .as_ref()
            .context("missing Trino CLI image")?;
        let jar = cx
            .reference()
            .trino_jdbc_driver
            .as_ref()
            .context("missing JDBC artifact")?;
        ensure!(image.version == "484");
        command
            .arg(cx.trino_port().to_string())
            .arg(image.bound_id()?)
            .arg(&jar.path);
    }
    command.observe_group_exit_until(deadline);
    let run = capture_command_until(
        command,
        tempfile::tempfile()?,
        tempfile::tempfile()?,
        deadline,
    )?;
    ensure!(
        run.group_exit_observed()
            && run.failures.is_empty()
            && !run.timed_out
            && run.output.status.success(),
        "G1 client phase {action} failed, see the phase receipt"
    );
    run.release_diagnostics()?;
    Ok(())
}

impl Scenario for G1 {
    fn name(&self) -> &'static str {
        match self.mode {
            Mode::Insecure => "auth-g1/insecure",
            Mode::Direct => "auth-g1/direct-https",
            Mode::Proxy => "auth-g1/trusted-proxy",
            Mode::Query => "auth-g1/query-identity",
            Mode::Connector => "auth-g1/connector-identity",
        }
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: match self.mode {
                Mode::Insecure => "trino.client",
                Mode::Direct => "rpc.trust",
                Mode::Proxy => "trino.protocol",
                Mode::Query => "query.admission",
                Mode::Connector => "iceberg.rest",
            },
            secondary: &["worker.membership", "role.configuration", "sql.session"],
        }
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut d = ScenarioDeclaration::container(file!())
            .with_workers(3)
            .with_programs(&["python3", "openssl"])
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_observation(ScenarioObservation::Prelaunch(
                "Process-bound renewal pause after one accepted worker announcement",
            ));
        d.owned_inputs.extend(
            [
                HELPER,
                "tests/system-test-runner/src/scenarios/auth_g1/protocol.rs",
            ]
            .map(|path| OwnedInput {
                path: path.into(),
                kind: InputKind::Container,
            }),
        );
        if matches!(self.mode, Mode::Insecure | Mode::Direct | Mode::Proxy) {
            d = d
                .with_fixture(ScenarioFixture::Docker)
                .with_environment(DOCKER_ENVIRONMENT)
                .with_references(&[ReferenceInput::TrinoImage, ReferenceInput::TrinoJdbcDriver]);
            d.owned_inputs.push(OwnedInput {
                path: JAVA.into(),
                kind: InputKind::Container,
            });
        }
        if self.mode == Mode::Proxy {
            d.owned_inputs.push(OwnedInput {
                path: "tests/system-test-runner/src/scenarios/auth_g1/TrustedEdge.java".into(),
                kind: InputKind::Member,
            });
        }
        if self.mode == Mode::Connector {
            d = d
                .with_fixture(ScenarioFixture::PrivateRest)
                .with_environment(DOCKER_ENVIRONMENT);
        }
        d
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut files = self.files.lock().unwrap();
        ensure!(files.is_none());
        let dir = files.insert(tempfile::tempdir()?).path();
        helper(root, dir, "prepare", None, deadline)?;
        let mut launch = if self.mode == Mode::Connector {
            self.rest.launch_config_until(root, deadline)?
        } else {
            ScenarioLaunchConfig::default()
        };
        let overlay = &mut launch.config_overlay;
        if self.mode != Mode::Connector {
            launch
                .child_environment
                .fe
                .insert("TZ".into(), "Asia/Tokyo".into());
            for (key, value) in [
                ("query.client.timeout", "40s"),
                ("query.max-length", "4096"),
                ("query.max-run-time", "45s"),
                ("max-recursion-depth", "3"),
            ] {
                overlay.set(RoleTarget::Fe, RoleFile::Config, key, value);
            }
            if self.mode == Mode::Query {
                overlay.set(RoleTarget::Fe, RoleFile::Config, "query.max-history", "0");
                overlay.set(
                    RoleTarget::Fe,
                    RoleFile::Config,
                    "query.min-expire-age",
                    "10s",
                );
                overlay.set(
                    RoleTarget::Fe,
                    RoleFile::Config,
                    "sql.forced-session-time-zone",
                    "Asia/Shanghai",
                );
            }
        }
        for role in [RoleTarget::Fe, RoleTarget::AllBe] {
            if self.mode == Mode::Connector {
                overlay.set(
                    role,
                    RoleFile::Sidecar,
                    "novarocks.runtime.internal-communication-ingress.ordinary-request-max-bytes",
                    REQUEST_BYTES.to_string(),
                );
            }
            overlay.set(role, RoleFile::GroupProvider, "group-provider.name", "file");
            overlay.set(
                role,
                RoleFile::GroupProvider,
                "file.group-file",
                dir.join("groups").display().to_string(),
            );
            overlay.set(role, RoleFile::GroupProvider, "file.refresh-period", "1s");
            if matches!(self.mode, Mode::Query | Mode::Direct | Mode::Proxy) {
                overlay.set(
                    role,
                    RoleFile::PasswordAuthenticator,
                    "password-authenticator.name",
                    "file",
                );
                overlay.set(
                    role,
                    RoleFile::PasswordAuthenticator,
                    "file.password-file",
                    dir.join("passwords").display().to_string(),
                );
                overlay.set(
                    role,
                    RoleFile::Config,
                    "http-server.authentication.type",
                    "PASSWORD",
                );
            }
            if matches!(self.mode, Mode::Query | Mode::Direct) {
                overlay.set(role, RoleFile::Config, "http-server.https.enabled", "true");
                overlay.set(
                    role,
                    RoleFile::Config,
                    "http-server.net.max-idle-time",
                    if self.mode == Mode::Query { "0s" } else { "2s" },
                );
                overlay.set(
                    role,
                    RoleFile::Config,
                    "http-server.authentication.allow-insecure-over-http",
                    if self.mode == Mode::Query {
                        "true"
                    } else {
                        "false"
                    },
                );
                if self.mode == Mode::Direct {
                    if role == RoleTarget::Fe {
                        overlay.set(
                            role,
                            RoleFile::Config,
                            "http-server.https.ssl-context.refresh-time",
                            "1s",
                        );
                    }
                    overlay.set(role, RoleFile::Config, "http-server.http.enabled", "false");
                    overlay.set(
                        role,
                        RoleFile::Config,
                        "internal-communication.https.required",
                        "true",
                    );
                } else {
                    overlay.set(role, RoleFile::Config, "http-server.https.port", "0");
                }
                if role == RoleTarget::Fe || self.mode == Mode::Query {
                    overlay.set(
                        role,
                        RoleFile::Config,
                        "http-server.https.keystore.path",
                        dir.join("server.pem").display().to_string(),
                    );
                }
            }
            if self.mode == Mode::Proxy {
                overlay.set(
                    role,
                    RoleFile::Config,
                    "http-server.process-forwarded",
                    "ACCEPT",
                );
                overlay.set(role, RoleFile::Config, "management.user", "novarocks-test");
            }
        }
        launch.rpc_trust_fixture = match self.mode {
            Mode::Direct => RpcTrustFixture::automatic_encoded_ip().with_primary(
                PrimaryFixture::AutomaticHttps {
                    password_file: Some(dir.join("password")),
                },
            ),
            Mode::Query => RpcTrustFixture::plaintext_ip().with_primary(PrimaryFixture::Dual),
            Mode::Insecure | Mode::Proxy => {
                RpcTrustFixture::plaintext_ip().with_primary(PrimaryFixture::RemoteHttp)
            }
            Mode::Connector => launch.rpc_trust_fixture,
        };
        Ok(launch)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        count: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        ensure!(count == 3);
        let mut plan = ClusterTestSessionPlan::new(deadline)?;
        let fe = plan.reserve_launch(RoleSlot::Coordinator)?;
        let identity = || DomainGrant {
            domain: "iceberg-observation".into(),
            grant_id: "operation-identity".into(),
            parameters: json!({"action":"operation-identity","max_markers":4096}),
        };
        let controls = |name: &str| (name.to_string(), "test-controls".to_owned());
        let workers = (0..count)
            .map(|index| plan.reserve_launch(RoleSlot::Backend(index)))
            .collect::<Result<Vec<_>>>()?;
        let mut replay_grant = None;
        if self.mode == Mode::Connector {
            let root = plan.reserve_transport("g1-header")?;
            let token = plan.fresh_domain_secret()?;
            let target = &workers[REPLAY_WORKER];
            let action = "node-execution-creation-header-ack-drop";
            let mut parameters = json!({
                "action":action, "root":root, "backend_index":REPLAY_WORKER,
                "statement_run_token":token, "target_session_id":target.session_id
            });
            replay_grant = Some(DomainGrant {
                domain: "native".into(),
                grant_id: "drop-header-ack".into(),
                parameters: parameters.clone(),
            });
            parameters["action"] = json!(format!("bind-{action}"));
            parameters["target_process_receipt"] = json!(target.process_receipt);
            let observe = DomainGrant {
                domain: "statement-observation".into(),
                grant_id: "connector-statement".into(),
                parameters: json!({"action":"observe","bearer_secret":plan.fresh_domain_secret()?}),
            };
            let bind = DomainGrant {
                domain: "native".into(),
                grant_id: "bind-header-ack".into(),
                parameters,
            };
            plan.authorize_launch(
                &fe,
                vec![identity(), observe, bind],
                vec![
                    controls("novarocks-server"),
                    controls("novarocks-coordinator"),
                    controls("novarocks-dev-controls"),
                    controls("novarocks-iceberg"),
                ],
            )?;
            *self.replay.lock().unwrap() = Some(SelectedStatement {
                sql: "INSERT INTO role_authority.role_identity.data SELECT sum(v) - 6 FROM role_authority.role_identity.data".into(),
                faults: vec![(REPLAY_WORKER, action)],
                deadline, token,
            });
        } else {
            plan.authorize_ordinary_launch(&fe)?;
        }
        let token = plan.fresh_domain_secret()?;
        *self.pause.lock().unwrap() = Some(RoleRendezvous::bind(&token)?);
        for (index, worker) in workers.into_iter().enumerate() {
            let mut grants = vec![];
            let mut capabilities = vec![
                controls("novarocks-server"),
                controls("novarocks-worker-server"),
            ];
            if index == 0 {
                grants.push(DomainGrant {
                    domain: ROLE_LIFECYCLE_DOMAIN.into(),
                    grant_id: ROLE_AFTER_ANNOUNCEMENT.into(),
                    parameters: json!({"point":ROLE_AFTER_ANNOUNCEMENT,"token":token}),
                });
            }
            if self.mode == Mode::Connector {
                if index == REPLAY_WORKER {
                    grants.push(
                        replay_grant
                            .take()
                            .context("missing selected creation header fault")?,
                    );
                }
                grants.push(identity());
                capabilities.push(controls("novarocks-iceberg"));
            }
            if grants.is_empty() {
                plan.authorize_ordinary_launch(&worker)?;
            } else {
                plan.authorize_launch(&worker, grants, capabilities)?;
            }
        }
        plan.validate_selected_intents(count)?;
        Ok(Some(plan))
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let lock = self.files.lock().unwrap();
        let dir = lock.as_ref().context("missing deployment material")?.path();
        let gate = self
            .pause
            .lock()
            .unwrap()
            .take()
            .context("missing renewal rendezvous")?;
        let held = gate.accept(cx.deadline())?;
        let actor = protocol::client(cx, self.mode, dir, "alice")?;
        let idle = if self.mode == Mode::Connector {
            None
        } else {
            let started = Instant::now();
            Some((started, actor.submit("SELECT 42")?))
        };
        protocol::placement(cx, &actor, held)?;
        if let Some((started, page)) = idle {
            protocol::settings(&actor, self.mode == Mode::Query)?;
            let cursor = page.next_uri()?.context("missing idle cursor")?;
            let detail = actor.bind_query_details(&page)?;
            loop {
                cx.remaining("observe configured client timeout")?;
                let state = actor.get(detail.uri())?.json()?;
                if state["state"] == "FAILED" {
                    ensure!(state["errorCode"]["name"] == "ABANDONED_QUERY");
                    ensure!(started.elapsed() >= Duration::from_secs(40));
                    ensure!(actor.get(&cursor)?.status == 404);
                    cx.action(format!(
                        "idle statement retired after {:?}",
                        started.elapsed()
                    ));
                    break;
                }
                ensure!(state["state"] == "QUEUED");
                std::thread::sleep(Duration::from_millis(200));
            }
        }
        protocol::exercise(cx, &actor, dir, self.mode)?;
        if self.mode == Mode::Direct {
            fs::write(dir.join("node.der"), cx.handle().automatic_http_root()?)?;
            let (fe, be) = cx.process_launch_identities();
            let ports = std::iter::once(fe)
                .chain(be)
                .map(|process| {
                    process
                        .ready
                        .as_ref()
                        .and_then(|r| r.https_port)
                        .context("missing primary HTTPS")
                })
                .collect::<Result<Vec<_>>>()?;
            fs::write(dir.join("endpoints.json"), serde_json::to_vec(&ports)?)?;
        }
        if self.mode == Mode::Insecure {
            protocol::listener_matrix(cx, dir)?;
        }
        match self.mode {
            Mode::Connector => {
                self.rest.run(cx)?;
                let selected = self
                    .replay
                    .lock()
                    .unwrap()
                    .take()
                    .context("missing original connector statement")?;
                protocol::connector(cx, &actor, dir, selected)?;
            }
            Mode::Query => {
                let port = cx
                    .process_launch_identities()
                    .0
                    .ready
                    .as_ref()
                    .and_then(|r| r.https_port)
                    .context("missing secure endpoint")?;
                fs::write(dir.join("endpoints.json"), serde_json::to_vec(&[port])?)?;
                helper(cx.scenario_root(), dir, "no-idle", None, cx.deadline())?;
                protocol::query_control(cx, &actor, dir)?;
                super::trino_protocol::drain(cx, &actor)?;
            }
            mode => helper(
                cx.scenario_root(),
                dir,
                match mode {
                    Mode::Direct => "direct",
                    Mode::Proxy => "proxy",
                    _ => "insecure",
                },
                Some(cx),
                cx.deadline(),
            )?,
        }
        Ok(())
    }
    fn teardown(&self) -> Result<()> {
        self.pause.lock().unwrap().take();
        let rest = if self.mode == Mode::Connector {
            self.rest.teardown()
        } else {
            Ok(())
        };
        if let Some(dir) = self.files.lock().unwrap().take() {
            dir.close()?;
        }
        rest
    }
}
