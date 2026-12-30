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

//! Real logins against a directory, a password file, asserted names and a
//! fixed identity, and how each session ends.

use super::*;
use crate::{
    actors::{auth_sources::*, trino_protocol::TrinoClient},
    scenario::{ScenarioFeatures, ScenarioFixture, ScenarioLaunchConfig},
    scenarios::{
        auth_sources::{LDAP, PASSWORD, PBKDF, bind_ldap_image},
        declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED},
    },
};
use base64::{Engine, engine::general_purpose::STANDARD};
use novarocks_cluster_harness::{
    CrossProcessCluster, PrimaryFixture, RoleFile, RoleTarget, RpcTrustFixture, TestClusterOwner,
};
use serde_json::json;
use std::{sync::Mutex, time::Duration};
use tempfile::TempDir;

/// Long enough for one request after a login.
const LIFETIME: Duration = Duration::from_secs(5);

#[derive(Default)]
pub(super) struct Authentication {
    state: Mutex<Option<State>>,
    ldap_image: Mutex<Option<String>>,
}

struct State {
    files: TempDir,
    directory: Directory,
    proxy: LdapProxy,
}

impl Scenario for Authentication {
    fn name(&self) -> &'static str {
        "web-ui/authentication"
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn private_installation(&self) -> bool {
        true
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "trino.client",
            secondary: &["role.configuration", "trino.protocol"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(3)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_fixture(ScenarioFixture::Docker)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_environment(&[LDAP]);
        inputs(&mut declaration);
        for path in [
            "src/actors/auth_sources.rs",
            "src/actors/auth_sources/directory.rs",
            "src/actors/auth_sources/docker.rs",
            "src/actors/auth_sources/issuer.rs",
            "src/scenarios/auth_sources.rs",
        ] {
            shared(&mut declaration, path);
        }
        declaration
    }
    fn bind_run_inputs(
        &self,
        inspect: &mut dyn FnMut(&str) -> Result<(String, String)>,
    ) -> Result<Value> {
        let (id, evidence) = bind_ldap_image(inspect)?;
        *self.ldap_image.lock().unwrap() = Some(id);
        Ok(evidence)
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self.state.lock().unwrap();
        ensure!(slot.is_none(), "one launch per scenario");
        install_minimal(&package_root(root))?;
        let files = tempfile::tempdir()?;
        let tls = TlsFixture::new(files.path())?;
        let image = self.ldap_image.lock().unwrap().take();
        let image = image.context("missing selected LDAP image")?;
        let directory = Directory::start(root, &image, PASSWORD, deadline)?;
        let proxy = directory.proxy(Some(&tls), true)?;
        let state = slot.insert(State {
            files,
            directory,
            proxy,
        });
        state.prepare()?;
        state.password_launch()
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let slot = self.state.lock().unwrap();
        let state = slot.as_ref().context("missing deployment")?;
        directory(cx, state)?;
        restart(cx)?;
        asserted(cx)?;
        fixed(cx)?;
        separate_passwords(cx, state)?;
        let mut logs = vec![cx.handle().fe_log_contents()?];
        for index in 0..3 {
            logs.push(cx.handle().be_log_contents(index)?);
        }
        ensure!(
            logs.iter()
                .all(|log| !log.contains("Trino-UI-Token") && !log.contains("ui-signing-secret")),
            "a role log holds session material"
        );
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let Some(mut state) = self.state.lock().unwrap().take() else {
            return Ok(());
        };
        let proxy = state.proxy.close();
        let directory = state.directory.close();
        proxy
            .and(directory)
            .and(state.files.close().map_err(Into::into))
    }
}

fn set(launch: &mut ScenarioLaunchConfig, role: RoleTarget, key: &str, value: impl Into<String>) {
    launch
        .config_overlay
        .set(role, RoleFile::Config, key, value.into());
}

impl State {
    fn path(&self, name: &str) -> String {
        self.files.path().join(name).display().to_string()
    }

    fn prepare(&self) -> Result<()> {
        let write = |name: &str, text: String| fs::write(self.files.path().join(name), text);
        write("password", PASSWORD.into())?;
        // The file also knows cold2, so a wrong fallback would admit it.
        write(
            "passwords",
            ["alice", "cold2", "filer"]
                .map(|user| format!("{user}:{PBKDF}\n"))
                .concat(),
        )?;
        write(
            "file",
            format!(
                "password-authenticator.name=file\nfile.password-file={}\n",
                self.path("passwords")
            ),
        )?;
        write(
            "ldap",
            format!(
                "password-authenticator.name=ldap\nldap.url={}\nldap.ssl.truststore.path={}\nldap.ssl.keystore.path={}\nldap.user-bind-pattern=uid=${{USER}},{BASE}\nldap.timeout.connect=2s\nldap.timeout.read=2s\n",
                self.proxy.url(),
                self.path("ca.pem"),
                self.path("client.pem")
            ),
        )?;
        write(
            "mapping.json",
            json!({"rules": [
                {"pattern": "cold(.*)", "user": "mapped_$1"},
                {"pattern": "(.*)"},
            ]})
            .to_string(),
        )?;
        self.policy(&["view"])?;
        write(
            "access",
            format!(
                "access-control.name=file\nsecurity.config-file={}\nsecurity.refresh-period=100ms\n",
                self.path("rules.json")
            ),
        )?;
        Ok(())
    }

    fn policy(&self, mapped: &[&str]) -> Result<()> {
        let rules = json!({
            "catalogs": [{"allow": "all"}],
            "system_information": [{"allow": ["read"]}],
            "queries": [
                {"user": "mapped_1", "allow": mapped},
                {"allow": ["execute"]},
            ],
        });
        let next = self.files.path().join("rules.next");
        fs::write(&next, rules.to_string())?;
        Ok(fs::rename(next, self.files.path().join("rules.json"))?)
    }

    fn https(&self, primary: PrimaryFixture, dual: bool) -> ScenarioLaunchConfig {
        let mut launch = ScenarioLaunchConfig {
            rpc_trust_fixture: RpcTrustFixture::automatic_encoded_ip().with_primary(primary),
            ..Default::default()
        };
        for role in [RoleTarget::Fe, RoleTarget::AllBe] {
            set(
                &mut launch,
                role,
                "http-server.http.enabled",
                dual.to_string(),
            );
            set(&mut launch, role, "http-server.https.enabled", "true");
            set(
                &mut launch,
                role,
                "internal-communication.https.required",
                "true",
            );
        }
        let pem = self.path("server.pem");
        set(
            &mut launch,
            RoleTarget::Fe,
            "http-server.https.keystore.path",
            pem,
        );
        launch
    }

    /// The directory answers first and the file second, on every role.
    fn password_launch(&self) -> Result<ScenarioLaunchConfig> {
        let primary = PrimaryFixture::PasswordHttps {
            user: "alice".into(),
            password_file: self.files.path().join("password"),
            dual: true,
        };
        let mut launch = self.https(primary, true);
        let sources = format!("{},{}", self.path("ldap"), self.path("file"));
        for role in [RoleTarget::Fe, RoleTarget::AllBe] {
            set(
                &mut launch,
                role,
                "http-server.authentication.type",
                "PASSWORD",
            );
            set(
                &mut launch,
                role,
                "password-authenticator.config-files",
                sources.clone(),
            );
        }
        set(
            &mut launch,
            RoleTarget::Fe,
            "http-server.authentication.password.user-mapping.file",
            self.path("mapping.json"),
        );
        set(
            &mut launch,
            RoleTarget::Fe,
            "access-control.config-files",
            self.path("access"),
        );
        Ok(launch)
    }
}

fn secure(cluster: &CrossProcessCluster, deadline: Instant) -> Result<Browser> {
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .tls_built_in_root_certs(false)
        .add_root_certificate(reqwest::Certificate::from_der(
            &cluster.automatic_http_root()?,
        )?)
        .timeout(deadline.saturating_duration_since(Instant::now()))
        .build()?;
    let port = cluster.runtime().fe_trino_port;
    Ok(Browser::new(client, format!("https://127.0.0.1:{port}")))
}

/// What the login page reads to choose its fields.
fn info(browser: &Browser, kind: &str, password: bool, user: Option<&str>) -> Result<()> {
    let value = browser.expect("/ui/auth/info", 200)?.json()?;
    let mut expected = json!({
        "authType": kind,
        "passwordAllowed": password,
        "authenticated": user.is_some(),
    });
    if let Some(user) = user {
        expected["username"] = user.into();
    }
    ensure!(value == expected, "unexpected login information {value}");
    Ok(())
}

fn refused(browser: &Browser, user: &str, password: Option<&str>) -> Result<()> {
    let mut browser = browser.clone();
    let reply = browser.login(user, password)?;
    ensure!(
        reply.status == 403 && browser.cookie.is_none() && reply.body.is_empty(),
        "a refused login of {user} answered {}",
        reply.status
    );
    browser.expect("/ui/api/query", 401)?;
    Ok(())
}

fn directory(cx: &mut ScenarioContext, state: &State) -> Result<()> {
    let deadline = cx.deadline();
    let port = cx.trino_port();
    let browser = secure(cx.handle(), deadline)?;
    info(&browser, "form", true, None)?;
    refused(&browser, "alice", Some("incorrect"))?;
    refused(&browser, "alice", None)?;

    let binds = state.proxy.binds("cold1");
    let mut request = browser.clone();
    let reply = request.login("cold1", Some(PASSWORD))?;
    ensure!(reply.status == 204 && state.proxy.binds("cold1") == binds + 1);
    let cookie = reply.header("set-cookie");
    ensure!(
        cookie.contains("; HttpOnly") && cookie.contains("; Secure") && cookie.contains("Path=/ui"),
        "a session cookie lost its attributes"
    );
    let mapped = request;
    // The page keeps the typed name until it asks again.
    info(&mapped, "form", true, Some("mapped_1"))?;
    let other = browser.logged_in_with("filer", Some(PASSWORD))?;
    info(&other, "form", true, Some("filer"))?;
    cx.action("Directory and file passwords open sessions under the mapped names");

    let login = format!("Basic {}", STANDARD.encode(format!("alice:{PASSWORD}")));
    let actor = TrinoClient::at_origin(
        &format!("https://auth.test:{port}"),
        "alice",
        deadline,
        &cx.scenario_root().join("alice"),
        Some((
            &fs::read(state.files.path().join("ca.pem"))?,
            ([127, 0, 0, 1], port).into(),
        )),
    )?
    .with_session(&[("authorization", &login)])
    .expecting_web_ui_links();
    let id = actor.execute("SELECT 42")?[0].json()?["id"]
        .as_str()
        .context("a query without an ID")?
        .to_owned();
    let detail = format!("/ui/api/query/{id}");
    let listed = |browser: &Browser| -> Result<bool> {
        let rows = browser.expect("/ui/api/query", 200)?.json()?;
        let rows = rows.as_array().context("the query list")?;
        Ok(rows.iter().any(|row| row["queryId"] == id.as_str()))
    };
    mapped.expect(&detail, 200)?;
    ensure!(listed(&mapped)?, "the mapped user lost a granted query");
    other.expect(&detail, 403)?;
    ensure!(!listed(&other)?, "a list shows a query without its right");
    browser.expect(&detail, 401)?;
    state.policy(&[])?;
    loop {
        cx.remaining("observe the withdrawn view right")?;
        if mapped.get(&detail)?.status == 403 {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    ensure!(!listed(&mapped)?, "a withdrawn right stays in the list");
    info(&mapped, "form", true, Some("mapped_1"))?;
    cx.action("An open session follows the mapped user's current query rights");

    // An outage is no refusal, so the file's correct password must not count.
    state.proxy.offline(true);
    let outage = refused(&browser, "cold2", Some(PASSWORD));
    state.proxy.offline(false);
    outage?;
    let recovered = browser.logged_in_with("cold2", Some(PASSWORD))?;
    info(&recovered, "form", true, Some("mapped_2"))?;
    cx.action("A directory outage refuses the login without reaching the next source");

    // Plain HTTP beside HTTPS: SQL and the page are up, logging in is not.
    let (fe, _) = cx.process_launch_identities();
    let plain = fe.ready.as_ref().and_then(|ready| ready.http_port);
    let plain = Browser::plain(plain.context("missing plain listener")?, deadline)?;
    info(&plain, "form", false, None)?;
    refused(&plain, "alice", Some(PASSWORD))?;
    refused(&plain, "alice", None)?;
    let mut carried = plain.clone();
    carried.cookie.clone_from(&other.cookie);
    carried.expect("/ui/api/query", 200)?;

    let form = "username=alice&password=password".to_owned();
    let reply = browser.send(
        Method::POST,
        "/ui/auth/login",
        Some(("application/x-www-form-urlencoded", form)),
    )?;
    ensure!(reply.status == 415, "a form post answered {}", reply.status);

    let mut leaving = other.clone();
    let reply = leaving.expect("/ui/auth/logout", 204)?;
    leaving.keep(&reply)?;
    ensure!(leaving.cookie.is_none(), "logging out kept the cookie");
    leaving.expect("/ui/api/query", 401)?;
    info(&leaving, "form", true, None)?;
    cx.action("Refused plaintext passwords and form posts, and ended a session");
    Ok(())
}

/// Without a configured secret, each process signs with its own.
fn restart(cx: &mut ScenarioContext) -> Result<()> {
    let deadline = cx.deadline();
    let before = secure(cx.handle(), deadline)?.logged_in_with("alice", Some(PASSWORD))?;
    before.expect("/ui/api/query", 200)?;
    cx.handle().restart_fe_until(deadline)?;
    let mut after = secure(cx.handle(), deadline)?;
    after.cookie = before.cookie;
    after.expect("/ui/api/query", 401)?;
    info(&after, "form", true, None)?;
    after
        .logged_in_with("alice", Some(PASSWORD))?
        .expect("/ui/api/query", 200)?;
    cx.action("A restarted coordinator refuses the sessions of its predecessor");
    Ok(())
}

fn with_peer(
    cx: &mut ScenarioContext,
    name: &str,
    launch: ScenarioLaunchConfig,
    body: impl FnOnce(&mut CrossProcessCluster, Instant) -> Result<()>,
) -> Result<()> {
    let mut peer = cx.launch_peer_cluster(name, launch)?;
    let result = body(&mut peer, cx.deadline());
    let stopped = peer.shutdown();
    result
        .with_context(|| format!("verify {name}"))
        .and(stopped)?;
    cx.action(format!("Verified {name}"));
    Ok(())
}

/// The default of a coordinator without authentication.
fn asserted(cx: &mut ScenarioContext) -> Result<()> {
    let mut launch = ScenarioLaunchConfig::default();
    let lifetime = format!("{}s", LIFETIME.as_secs());
    set(
        &mut launch,
        RoleTarget::Fe,
        "web-ui.session-timeout",
        lifetime,
    );
    with_peer(cx, "asserted-names", launch, |peer, deadline| {
        let browser = Browser::plain(peer.runtime().fe_http_port, deadline)?;
        info(&browser, "form", false, None)?;
        refused(&browser, "viewer", Some(PASSWORD))?;
        refused(&browser, "", None)?;
        let viewer = browser.logged_in("viewer")?;
        let started = Instant::now();
        info(&viewer, "form", false, Some("viewer"))?;
        viewer.expect("/ui/api/query", 200)?;
        std::thread::sleep((LIFETIME + Duration::from_secs(1)).saturating_sub(started.elapsed()));
        viewer.expect("/ui/api/query", 401)?;
        info(&viewer, "form", false, None)
    })
}

fn fixed(cx: &mut ScenarioContext) -> Result<()> {
    let mut launch = ScenarioLaunchConfig::default();
    set(
        &mut launch,
        RoleTarget::Fe,
        "web-ui.authentication.type",
        "FIXED",
    );
    set(&mut launch, RoleTarget::Fe, "web-ui.user", "wall_display");
    with_peer(cx, "fixed-user", launch, |peer, deadline| {
        let browser = Browser::plain(peer.runtime().fe_http_port, deadline)?;
        info(&browser, "fixed", false, Some("wall_display"))?;
        browser.expect("/ui/api/query", 200)?;
        browser.expect("/ui/auth/logout", 404)?;
        let mut login = browser.clone();
        ensure!(login.login("viewer", None)?.status == 404);
        Ok(())
    })
}

/// A UI password must not open SQL when SQL accepts only bearer tokens. Its
/// configured secret keeps a session across a restart.
fn separate_passwords(cx: &mut ScenarioContext, state: &State) -> Result<()> {
    let key = SigningKey::new("ui", Algorithm::Es256)?;
    let token = state.files.path().join("token");
    fs::write(&token, key.token("alice", None)?)?;
    fs::write(state.files.path().join("jwt.pem"), key.pem()?)?;
    let primary = PrimaryFixture::BearerHttps {
        token_file: token,
        dual: false,
    };
    let mut launch = state.https(primary, false);
    for role in [RoleTarget::Fe, RoleTarget::AllBe] {
        set(&mut launch, role, "http-server.authentication.type", "JWT");
        let pem = state.path("jwt.pem");
        set(
            &mut launch,
            role,
            "http-server.authentication.jwt.key-file",
            pem,
        );
    }
    for (key, value) in [
        ("web-ui.authentication.type", "FORM".to_owned()),
        ("web-ui.shared-secret", "ui-signing-secret".to_owned()),
        ("password-authenticator.config-files", state.path("file")),
    ] {
        set(&mut launch, RoleTarget::Fe, key, value);
    }
    with_peer(cx, "separate-passwords", launch, |peer, deadline| {
        let browser = secure(peer, deadline)?;
        info(&browser, "form", true, None)?;
        let viewer = browser.logged_in_with("filer", Some(PASSWORD))?;
        viewer.expect("/ui/api/query", 200)?;
        let sql = viewer
            .client
            .post(format!("{}/v1/statement", viewer.origin))
            .basic_auth("filer", Some(PASSWORD))
            .body("SELECT 1")
            .send()
            .map_err(reqwest::Error::without_url)?;
        ensure!(sql.status() == 401, "a UI password opened SQL");
        peer.restart_fe_until(deadline)?;
        let mut after = secure(peer, deadline)?;
        after.cookie = viewer.cookie;
        info(&after, "form", true, Some("filer"))?;
        after.expect("/ui/api/query", 200)?;
        Ok(())
    })
}
