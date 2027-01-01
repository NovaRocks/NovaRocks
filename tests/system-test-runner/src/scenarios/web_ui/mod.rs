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

//! The web UI of a real coordinator, read by an ordinary HTTP client. What a
//! page draws from these answers is checked by a person.

use crate::{
    runner::installation::installation_root,
    scenario::{Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnv},
};
use anyhow::{Context, Result, ensure};
use novarocks_test_support::{ManagedCommand, capture_command_until};
use reqwest::{
    Method,
    blocking::Client,
    header::{HeaderMap, SET_COOKIE},
};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    time::Instant,
};

mod authentication;
mod execution_diagnostics;
mod installation;
mod query_management;

pub(super) const PACKAGE: ScenarioEnv = ScenarioEnv::required_file(
    "NOVA_WEB_UI_JAR",
    "Unmodified io.trino:trino-web-ui:484 JAR",
);

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(installation::Installation),
        Box::new(authentication::Authentication::default()),
        Box::new(query_management::QueryManagement::default()),
        Box::new(execution_diagnostics::ExecutionDiagnostics::default()),
    ]
}

fn shared(declaration: &mut ScenarioDeclaration, path: &str) {
    // Some of these are actors and the runner, outside the scenario directory.
    declaration
        .owned_inputs
        .push(novarocks_test_functional_catalog::OwnedInput {
            path: format!("tests/system-test-runner/{path}"),
            kind: novarocks_test_functional_catalog::InputKind::Container,
        });
}

/// Files behind every scenario of this group.
pub(super) fn inputs(declaration: &mut ScenarioDeclaration) {
    for path in [
        "src/runner/installation.rs",
        "src/scenarios/web_ui/mod.rs",
        "src/scenarios/web_ui/unpack.py",
    ] {
        shared(declaration, path);
    }
}

pub(super) fn install_package(root: &Path, deadline: Instant) -> Result<()> {
    let jar = PathBuf::from(PACKAGE.read()?);
    unpack(&jar, &package_root(root), deadline)?;
    record_package(root, &jar)?;
    Ok(())
}

/// Capture the actual private installation before the runner removes it.
fn record_package(root: &Path, jar: &Path) -> Result<BTreeMap<String, Vec<u8>>> {
    let official = files(&package_root(root))?;
    let digests = official
        .iter()
        .map(|(path, body)| (path, format!("{:x}", Sha256::digest(body))))
        .collect::<BTreeMap<_, _>>();
    let mut server = Sha256::new();
    let program = installation_root(root).join("bin/novarocks");
    std::io::copy(&mut fs::File::open(program)?, &mut server)?;
    fs::write(
        root.join("web-ui-package.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "program": "installation/bin/novarocks",
            "program_sha256": format!("{:x}", server.finalize()),
            "jar_sha256": format!("{:x}", Sha256::digest(fs::read(jar)?)),
            "files": digests,
        }))?,
    )?;
    Ok(official)
}

fn files(root: &Path) -> Result<BTreeMap<String, Vec<u8>>> {
    let mut found = BTreeMap::new();
    let mut pending = vec![root.to_owned()];
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(directory)? {
            let path = entry?.path();
            if path.is_dir() {
                pending.push(path);
                continue;
            }
            let name = path.strip_prefix(root)?.to_str().context("file name")?;
            found.insert(name.replace('\\', "/"), fs::read(&path)?);
        }
    }
    Ok(found)
}

/// Where this scenario's own servers look for the UI files.
pub(super) fn package_root(scenario_root: &Path) -> PathBuf {
    installation_root(scenario_root).join("web-ui")
}

/// The smallest installation that a coordinator accepts.
pub(super) fn install_minimal(root: &Path) -> Result<()> {
    for tree in ["assets", "static"] {
        fs::create_dir_all(root.join(tree))?;
    }
    fs::write(root.join("index.html"), "<html>minimal</html>")?;
    fs::write(root.join("assets/app.js"), "export {}\n")?;
    Ok(())
}

/// Take `webapp/dist` out of the official JAR and leave the rest of it.
fn unpack(jar: &Path, root: &Path, deadline: Instant) -> Result<()> {
    let mut command = ManagedCommand::new("python3");
    command
        .args(["-I", "-B"])
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/scenarios/web_ui/unpack.py"))
        .arg(jar)
        .arg(root);
    command.observe_group_exit_until(deadline);
    let run = capture_command_until(
        command,
        tempfile::tempfile()?,
        tempfile::tempfile()?,
        deadline,
    )?;
    let ok = run.group_exit_observed()
        && !run.timed_out
        && run.failures.is_empty()
        && run.output.status.success();
    let detail = String::from_utf8_lossy(&run.output.stderr).into_owned();
    run.release_diagnostics()?;
    ensure!(ok, "unpack the web UI package: {detail}");
    Ok(())
}

pub(super) struct Reply {
    status: u16,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl Reply {
    fn header(&self, name: &str) -> &str {
        self.headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
    }

    pub(super) fn json(&self) -> Result<Value> {
        ensure!(
            self.status == 200,
            "expected JSON, got HTTP {}",
            self.status
        );
        serde_json::from_slice(&self.body).context("decode a web UI answer")
    }
}

/// Keeps the one session cookie, as a browser would, and follows nothing.
#[derive(Clone)]
pub(super) struct Browser {
    client: Client,
    origin: String,
    cookie: Option<String>,
}

impl Browser {
    fn new(client: Client, origin: impl Into<String>) -> Self {
        Self {
            client,
            origin: origin.into(),
            cookie: None,
        }
    }

    pub(super) fn plain(port: u16, deadline: Instant) -> Result<Self> {
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(deadline.saturating_duration_since(Instant::now()))
            .build()?;
        Ok(Self::new(client, format!("http://127.0.0.1:{port}")))
    }

    fn send(&self, method: Method, path: &str, body: Option<(&str, String)>) -> Result<Reply> {
        let mut request = self
            .client
            .request(method.clone(), format!("{}{path}", self.origin));
        if let Some(cookie) = &self.cookie {
            request = request.header("cookie", cookie);
        }
        if let Some((kind, body)) = body {
            request = request.header("content-type", kind).body(body);
        }
        let response = request
            .send()
            .map_err(reqwest::Error::without_url)
            .with_context(|| format!("{method} {path}"))?;
        Ok(Reply {
            status: response.status().as_u16(),
            headers: response.headers().clone(),
            body: response
                .bytes()
                .map_err(reqwest::Error::without_url)?
                .to_vec(),
        })
    }

    fn get(&self, path: &str) -> Result<Reply> {
        self.send(Method::GET, path, None)
    }

    /// Read one body both ways. Returns the plain body and its gzip size.
    fn compressed(&self, path: &str) -> Result<(Vec<u8>, usize)> {
        let mut request = self
            .client
            .get(format!("{}{path}", self.origin))
            .header("accept-encoding", "gzip");
        if let Some(cookie) = &self.cookie {
            request = request.header("cookie", cookie);
        }
        let response = request.send().map_err(reqwest::Error::without_url)?;
        ensure!(
            response.status() == 200
                && response
                    .headers()
                    .get("content-encoding")
                    .is_some_and(|coding| coding == "gzip"),
            "{path} was not compressed: {:?}",
            response.headers()
        );
        let sent = response.bytes().map_err(reqwest::Error::without_url)?;
        let mut body = Vec::new();
        std::io::Read::read_to_end(&mut flate2::read::GzDecoder::new(&sent[..]), &mut body)?;
        Ok((body, sent.len()))
    }

    pub(super) fn expect(&self, path: &str, status: u16) -> Result<Reply> {
        let reply = self.get(path)?;
        ensure!(
            reply.status == status,
            "GET {path} answered {} instead of {status}",
            reply.status
        );
        Ok(reply)
    }

    /// Log in and keep the session of a successful answer.
    fn login(&mut self, user: &str, password: Option<&str>) -> Result<Reply> {
        let form = serde_json::json!({"username": user, "password": password});
        let reply = self.send(
            Method::POST,
            "/ui/auth/login",
            Some(("application/json", form.to_string())),
        )?;
        self.keep(&reply)?;
        Ok(reply)
    }

    fn keep(&mut self, reply: &Reply) -> Result<()> {
        for value in reply.headers.get_all(SET_COOKIE) {
            let value = value.to_str()?;
            let pair = value.split(';').next().unwrap_or_default();
            self.cookie = (!value.contains("Max-Age=0")).then(|| pair.to_owned());
        }
        Ok(())
    }

    pub(super) fn logged_in(&self, user: &str) -> Result<Self> {
        self.logged_in_with(user, None)
    }

    fn logged_in_with(&self, user: &str, password: Option<&str>) -> Result<Self> {
        let mut browser = self.clone();
        browser.cookie = None;
        let reply = browser.login(user, password)?;
        ensure!(
            reply.status == 204 && browser.cookie.is_some(),
            "{user} cannot log in: HTTP {}",
            reply.status
        );
        Ok(browser)
    }

    /// The buttons of the official pages send this text.
    fn kill(&self, id: &str) -> Result<u16> {
        let path = format!("/ui/api/query/{id}/killed");
        let body = Some(("text/plain", "Canceled via web UI".to_owned()));
        Ok(self.send(Method::PUT, &path, body)?.status)
    }
}

/// Every query-bearing entry of a coordinator without the UI.
fn verify_closed(browser: &Browser) -> Result<()> {
    for path in [
        "/",
        "/ui",
        "/ui/",
        "/ui/auth/info",
        "/ui/api/query",
        "/ui/api/stats",
        "/ui/assets/app.js",
    ] {
        browser.expect(path, 404)?;
    }
    Ok(())
}
