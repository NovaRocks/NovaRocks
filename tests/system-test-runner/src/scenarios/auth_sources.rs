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

//! Real role directories. Private inputs live outside the evidence directory.
use super::{
    declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED},
    role_startup::RoleRendezvous,
};
use crate::{
    actors::{auth_sources::*, trino_protocol::TrinoClient},
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnv, ScenarioFeatures,
        ScenarioFixture, ScenarioLaunchConfig, ScenarioObservation,
    },
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use novarocks_cluster_harness::{
    CrossProcessCluster, PrimaryFixture, RoleFile, RoleTarget, RpcTrustFixture, TestClusterOwner,
    isolated_iceberg_rest::LocalWarehouseRestFixture,
    reference_inputs::ReferenceInput,
    test_sessions::{ClusterTestSessionPlan, RoleSlot},
};
use novarocks_dev_controls::{ROLE_LIFECYCLE_DOMAIN, ROLE_REFRESH_JWKS, session::DomainGrant};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use serde_json::json;
use std::{
    fs,
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};
use tempfile::TempDir;

mod concurrency;
mod directory;
mod group_access;
mod groups;
mod http;
mod keys;
mod mixed;
use http::*;

pub(super) const LDAP: ScenarioEnv = ScenarioEnv::required_file(
    "NOVA_AUTH_LDAP_RESULT",
    "Provisioned OpenLDAP image receipt",
);
pub(super) const PASSWORD: &str = "password";
pub(super) const PBKDF: &str = "1000:5b4240333032306164:f38d165fce8ce42f59d366139ef5d9e1ca1247f0e06e503ee1a611dd9ec40876bb5edb8409f5abe5504aab6628e70cfb3d3a18e99d70357d295002c3d0a308a0";
const ROLES: [RoleTarget; 4] = [
    RoleTarget::Fe,
    RoleTarget::Be(0),
    RoleTarget::Be(1),
    RoleTarget::Be(2),
];
const NAMES: [&str; 4] = ["fe", "be0", "be1", "be2"];

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Bind,
    Concurrent,
    Keys,
    Mixed,
    Groups,
    GroupAccess,
}

struct Sources {
    mode: Mode,
    state: Mutex<Option<State>>,
    ldap_image: Mutex<Option<String>>,
}

struct State {
    files: TempDir,
    directory: Option<Directory>,
    proxies: Vec<LdapProxy>,
    old: SigningKey,
    new: SigningKey,
    issuer: Option<Issuer>,
    gates: keys::Rounds,
    rest: Option<LocalWarehouseRestFixture>,
}

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    [
        Mode::Bind,
        Mode::Concurrent,
        Mode::Keys,
        Mode::Mixed,
        Mode::Groups,
        Mode::GroupAccess,
    ]
    .into_iter()
    .map(|mode| {
        Box::new(Sources {
            mode,
            state: Mutex::default(),
            ldap_image: Mutex::default(),
        }) as Box<dyn Scenario>
    })
    .collect()
}

/// Resolve the provisioned directory image to the identity that will run.
pub(super) fn bind_ldap_image(
    inspect: &mut dyn FnMut(&str) -> Result<(String, String)>,
) -> Result<(String, serde_json::Value)> {
    let receipt: serde_json::Value =
        serde_json::from_slice(&fs::read(LDAP.read()?)?).context("decode LDAP image receipt")?;
    let image = receipt["images"]["ldap"]["image_id"]
        .as_str()
        .context("missing LDAP image ID")?;
    ensure!(
        image
            .strip_prefix("sha256:")
            .is_some_and(|id| id.len() == 64
                && id
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())),
        "invalid LDAP image identity"
    );
    let (id, platform) = inspect(image).context("LDAP image")?;
    ensure!(id == image, "prepared LDAP image identity changed");
    let evidence = json!({"ldap_image":{"image_id":id,"platform":platform}});
    Ok((id, evidence))
}

impl Scenario for Sources {
    fn name(&self) -> &'static str {
        match self.mode {
            Mode::Bind => "auth-2/ldap-bind",
            Mode::Concurrent => "auth-2/ldap-concurrency",
            Mode::Keys => "auth-2/jwt-keys",
            Mode::Mixed => "auth-2/mixed-identity",
            Mode::Groups => "auth-10/ldap-groups",
            Mode::GroupAccess => "auth-10/ldap-group-access",
        }
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: match self.mode {
                Mode::Bind => "trino.client",
                Mode::Concurrent => "role.health",
                Mode::Keys => "trino.protocol",
                Mode::Mixed | Mode::Groups | Mode::GroupAccess => "sql.session",
            },
            // Only domains this mode asserts for itself. `http::controls` checks
            // who may stop a query, so it does not claim `query.cancel`.
            secondary: match self.mode {
                Mode::Bind | Mode::Keys => &["role.configuration"],
                Mode::Concurrent => &[],
                Mode::Mixed => &["role.configuration", "worker.membership"],
                Mode::Groups => &["trino.interop"],
                Mode::GroupAccess => &["query.admission", "catalog.view"],
            },
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut d = ScenarioDeclaration::container(file!())
            .with_workers(3)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_fixture(if self.mode == Mode::GroupAccess {
                ScenarioFixture::PrivateLocalWarehouseRest
            } else {
                ScenarioFixture::Docker
            })
            .with_environment(DOCKER_ENVIRONMENT);
        let jdbc = matches!(self.mode, Mode::Bind | Mode::Keys);
        if jdbc {
            d = d.with_references(&[ReferenceInput::TrinoImage, ReferenceInput::TrinoJdbcDriver]);
        }
        if self.mode == Mode::Groups {
            d = d.with_references(&[ReferenceInput::TrinoImage]);
        }
        if self.mode != Mode::Keys {
            d = d.with_environment(&[LDAP]);
        }
        if matches!(self.mode, Mode::Keys | Mode::Mixed) {
            d = d.with_observation(ScenarioObservation::Prelaunch(
                "Role-bound single-use normal JWKS refresh wakeups",
            ));
        }
        let mut add = |path: &str, kind| {
            d.owned_inputs.push(OwnedInput {
                path: format!("tests/system-test-runner/src/{path}"),
                kind,
            })
        };
        for path in [
            "actors/auth_sources.rs",
            "actors/auth_sources/issuer.rs",
            "actors/auth_sources/docker.rs",
            "scenarios/auth_sources/http.rs",
            "scenarios/auth_sources/keys.rs",
        ] {
            add(path, InputKind::Container);
        }
        if self.mode != Mode::Keys {
            add("actors/auth_sources/directory.rs", InputKind::Container);
        }
        if jdbc {
            add("scenarios/auth_g1/IdentityProbe.java", InputKind::Container);
        }
        match self.mode {
            Mode::Keys => add("scenarios/auth_g1/protocol.rs", InputKind::Container),
            Mode::Bind => add("scenarios/auth_sources/directory.rs", InputKind::Member),
            Mode::Concurrent => add("scenarios/auth_sources/concurrency.rs", InputKind::Member),
            Mode::Mixed => add("scenarios/auth_sources/mixed.rs", InputKind::Member),
            Mode::Groups => add("scenarios/auth_sources/groups.rs", InputKind::Member),
            Mode::GroupAccess => {
                add("scenarios/auth_sources/group_access.rs", InputKind::Member);
                d.owned_inputs.extend(group_access::template_inputs());
            }
        }
        d
    }
    fn bind_run_inputs(
        &self,
        inspect: &mut dyn FnMut(&str) -> Result<(String, String)>,
    ) -> Result<serde_json::Value> {
        if self.mode == Mode::Keys {
            return Ok(json!({}));
        }
        let (id, evidence) = bind_ldap_image(inspect)?;
        *self.ldap_image.lock().unwrap() = Some(id);
        Ok(evidence)
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self.state.lock().unwrap();
        ensure!(slot.is_none());
        let files = tempfile::tempdir()?;
        let dir = files.path();
        let tls = TlsFixture::new(dir)?;
        let old = SigningKey::new("old", Algorithm::Es256)?;
        let new = SigningKey::new("new", Algorithm::Es512)?;
        fs::write(dir.join("groups"), "analysts:alice,bob\n")?;
        let mut directory = None;
        let mut proxies = vec![];
        if self.mode != Mode::Keys {
            fs::write(dir.join("password"), PASSWORD)?;
            let image = self
                .ldap_image
                .lock()
                .unwrap()
                .take()
                .context("missing selected LDAP image")?;
            let db = Directory::start(root, &image, PASSWORD, deadline)?;
            for (encrypted, client) in [(true, true), (true, false), (false, false)] {
                proxies.push(db.proxy(encrypted.then_some(&tls), client)?);
            }
            directory = Some(db);
            if self.mode != Mode::Concurrent {
                let users: &[&str] = match self.mode {
                    Mode::Groups | Mode::GroupAccess => {
                        &["alice", "carol", "erin", "ghost", "admin", "dana"]
                    }
                    _ => &["alice", "alice@corp", "bob"],
                };
                let passwords: String = users
                    .iter()
                    .map(|user| format!("{user}:{PBKDF}\n"))
                    .collect();
                fs::write(dir.join("passwords"), passwords)?;
                fs::write(
                    dir.join("file"),
                    format!(
                        "password-authenticator.name=file\nfile.password-file={}\n",
                        dir.join("passwords").display()
                    ),
                )?;
            }
        }
        let issuer = if matches!(self.mode, Mode::Keys | Mode::Mixed) {
            Some(Issuer::start(Some(&tls), &[&old])?)
        } else {
            None
        };
        if self.mode != Mode::Bind {
            fs::write(dir.join("token"), old.token("alice@corp", None)?)?;
            fs::write(dir.join("old.pem"), old.pem()?)?;
        }
        let state = slot.insert(State {
            files,
            directory,
            proxies,
            old,
            new,
            issuer,
            gates: Default::default(),
            rest: None,
        });
        let bearer = matches!(self.mode, Mode::Concurrent | Mode::Keys | Mode::Mixed);
        let mut launch = state.base(bearer, self.mode == Mode::Mixed);
        match self.mode {
            Mode::Keys => state.remote(&mut launch, state.issuer.as_ref().unwrap(), "JWT"),
            Mode::Bind => directory::configure(state, &mut launch)?,
            Mode::Concurrent => concurrency::configure(state, &mut launch)?,
            Mode::Mixed => mixed::configure(state, &mut launch)?,
            Mode::Groups => launch = groups::launch(state, groups::MEMBER_OF)?,
            Mode::GroupAccess => launch = group_access::configure(state, root, deadline)?,
        }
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
        if !matches!(self.mode, Mode::Keys | Mode::Mixed) {
            return Ok(None);
        }
        let mut slot = self.state.lock().unwrap();
        let state = slot.as_mut().context("missing launch state")?;
        state
            .gates
            .plan(
                deadline,
                if self.mode == Mode::Keys {
                    keys::ROUNDS
                } else {
                    2
                },
            )
            .map(Some)
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let mut slot = self.state.lock().unwrap();
        let state = slot.as_mut().context("missing deployment")?;
        match self.mode {
            Mode::Bind => directory::run(cx, state),
            Mode::Concurrent => concurrency::run(cx, state),
            Mode::Keys => keys::run(cx, state),
            Mode::Mixed => mixed::run(cx, state),
            Mode::Groups => groups::run(cx, state),
            Mode::GroupAccess => group_access::run(cx, state),
        }?;
        let token = fs::read_to_string(state.dir().join("token")).ok();
        for log in logs(cx.handle())? {
            ensure!(
                !log.contains("BEGIN PRIVATE KEY")
                    && !log.contains("synthetic-service-rejected")
                    && !log.contains(LOOKUP_PASSWORD)
                    && token.as_ref().is_none_or(|s| !log.contains(s)),
                "authentication input in role log"
            );
        }
        Ok(())
    }
    fn teardown(&self) -> Result<()> {
        let Some(mut state) = self.state.lock().unwrap().take() else {
            return Ok(());
        };
        let mut result = Ok(());
        for proxy in &mut state.proxies {
            result = result.and(proxy.close());
        }
        if let Some(db) = state.directory.as_mut() {
            result = result.and(db.close());
        }
        if let Some(issuer) = state.issuer.as_mut() {
            result = result.and(issuer.close());
        }
        if let Some(rest) = state.rest.as_mut() {
            result = result.and(rest.shutdown());
        }
        result.and(state.files.close().map_err(Into::into))
    }
}

fn logs(cluster: &CrossProcessCluster) -> Result<[String; 4]> {
    Ok([
        cluster.fe_log_contents()?,
        cluster.be_log_contents(0)?,
        cluster.be_log_contents(1)?,
        cluster.be_log_contents(2)?,
    ])
}

fn set(launch: &mut ScenarioLaunchConfig, target: RoleTarget, key: &str, value: impl Into<String>) {
    launch
        .config_overlay
        .set(target, RoleFile::Config, key, value);
}

impl State {
    fn dir(&self) -> &Path {
        self.files.path()
    }
    fn path(&self, name: &str) -> String {
        self.dir().join(name).display().to_string()
    }
    fn base(&self, bearer: bool, dual: bool) -> ScenarioLaunchConfig {
        let groups = [
            ("group-provider.name", "file".to_owned()),
            ("file.group-file", self.path("groups")),
        ];
        self.with_groups(bearer, dual, &groups)
    }
    /// Every role reads the same group source.
    fn with_groups(
        &self,
        bearer: bool,
        dual: bool,
        groups: &[(&str, String)],
    ) -> ScenarioLaunchConfig {
        let primary = if bearer {
            PrimaryFixture::BearerHttps {
                token_file: self.dir().join("token"),
                dual,
            }
        } else {
            PrimaryFixture::AutomaticHttps {
                password_file: Some(self.dir().join("password")),
            }
        };
        let mut launch = ScenarioLaunchConfig {
            rpc_trust_fixture: RpcTrustFixture::automatic_encoded_ip().with_primary(primary),
            ..Default::default()
        };
        for role in [RoleTarget::Fe, RoleTarget::AllBe] {
            for (k, v) in [
                (
                    "http-server.http.enabled",
                    if dual { "true" } else { "false" },
                ),
                ("http-server.https.enabled", "true"),
                ("internal-communication.https.required", "true"),
            ] {
                set(&mut launch, role, k, v);
            }
            if bearer {
                set(
                    &mut launch,
                    role,
                    "http-server.authentication.jwt.user-mapping.pattern",
                    "(.*)@corp",
                );
            }
            for (key, value) in groups {
                launch
                    .config_overlay
                    .set(role, RoleFile::GroupProvider, *key, value.as_str());
            }
        }
        set(
            &mut launch,
            RoleTarget::Fe,
            "http-server.https.keystore.path",
            self.path("server.pem"),
        );
        launch
            .child_environment
            .fe
            .insert("TZ".into(), "Asia/Tokyo".into());
        for (key, value) in [
            ("query.client.timeout", "40s"),
            ("query.max-length", "4096"),
            ("query.max-run-time", "45s"),
            ("max-recursion-depth", "3"),
            ("http-server.net.max-idle-time", "2s"),
        ] {
            set(&mut launch, RoleTarget::Fe, key, value);
        }
        launch
    }
    fn remote(&self, launch: &mut ScenarioLaunchConfig, issuer: &Issuer, methods: &str) {
        for env in [
            &mut launch.child_environment.fe,
            &mut launch.child_environment.be,
        ] {
            env.insert("SSL_CERT_FILE".into(), self.path("ca.pem"));
        }
        for (role, name) in ROLES.into_iter().zip(NAMES) {
            set(launch, role, "http-server.authentication.type", methods);
            set(
                launch,
                role,
                "http-server.authentication.jwt.key-file",
                issuer.url(name),
            );
        }
    }
    fn passwords(&self, launch: &mut ScenarioLaunchConfig, target: RoleTarget, files: &[&str]) {
        set(
            launch,
            target,
            "password-authenticator.config-files",
            files
                .iter()
                .map(|file| self.path(file))
                .collect::<Vec<_>>()
                .join(","),
        );
    }
    fn plugin(&self, name: &str, index: usize, settings: &str) -> Result<()> {
        let tls = if index == 2 {
            "ldap.allow-insecure=true".into()
        } else {
            format!(
                "ldap.ssl.truststore.path={}\nldap.ssl.keystore.path={}",
                self.path("ca.pem"),
                self.path("client.pem")
            )
        };
        fs::write(
            self.dir().join(name),
            format!(
                "password-authenticator.name=ldap\nldap.url={}\n{tls}\n{settings}\n",
                self.proxies[index].url()
            ),
        )?;
        Ok(())
    }
}
