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

//! The same program and role directory without the package, with it, with
//! another one, switched off and without it again.

use super::*;
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{ScenarioFeatures, ScenarioLaunchConfig},
    scenarios::declarations::EXPLICIT_DISTRIBUTED,
};
use novarocks_cluster_harness::{RoleFile, RoleTarget, TestClusterOwner};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub(super) struct Installation;

impl Scenario for Installation {
    fn name(&self) -> &'static str {
        "web-ui/installation"
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn private_installation(&self) -> bool {
        true
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "role.configuration",
            secondary: &["trino.protocol"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(3)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_environment(&[PACKAGE]);
        inputs(&mut declaration);
        declaration
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let jar = PathBuf::from(PACKAGE.read()?);
        let root = package_root(cx.scenario_root());
        let deadline = cx.deadline();
        let browser = Browser::plain(cx.fe_http_port(), deadline)?;

        ensure!(preview(cx)? == "false", "preview found a UI without files");
        verify_closed(&browser)?;
        let absent = query(cx, "absent", false)?;
        cx.action("Without the package every UI path is absent and links are native");

        cx.handle()
            .restart_fe_with_after_exit_hook(&mut || unpack(&jar, &root, deadline))?;
        let official = files(&root)?;
        let digests = official
            .iter()
            .map(|(path, body)| (path, hex(body)))
            .collect::<BTreeMap<_, _>>();
        fs::write(
            cx.scenario_root().join("web-ui-package.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "jar_sha256": hex(&fs::read(&jar)?),
                "files": digests,
            }))?,
        )?;
        ensure!(preview(cx)? == "true", "preview missed the installed UI");
        verify_files(&browser, &official)?;
        verify_policies(&browser)?;
        let viewer = browser.logged_in("viewer")?;
        let gone = viewer.expect(&format!("/ui/api/query/{absent}"), 410)?;
        ensure!(gone.header("cache-control") == "no-store");
        let first = query(cx, "installed", true)?;
        let detail = viewer
            .expect(&format!("/ui/api/query/{first}"), 200)?
            .json()?;
        ensure!(detail["queryId"] == first && detail["state"] == "FINISHED");
        for index in 0..3 {
            let port = cx.handle().runtime().be[index].http;
            verify_closed(&Browser::plain(port, deadline)?)?;
        }
        cx.action(format!(
            "Served {} official files byte for byte, and no Worker serves any",
            official.len()
        ));

        // The running coordinator keeps the package that it read at startup.
        fs::remove_dir_all(&root)?;
        install_minimal(&root)?;
        verify_files(&browser, &official)?;
        browser.expect("/ui/assets/app.js", 404)?;
        cx.handle()
            .restart_fe_with_after_exit_hook(&mut || Ok(()))?;
        let replaced = files(&root)?;
        verify_files(&browser, &replaced)?;
        for path in official.keys().filter(|path| !replaced.contains_key(*path)) {
            browser.expect(&format!("/ui/{path}"), 404)?;
        }
        let viewer = browser.logged_in("viewer")?;
        viewer.expect(&format!("/ui/api/query/{first}"), 410)?;
        query(cx, "replaced", true)?;
        cx.action("Replacing the files takes effect at the next start");

        let mut off = ScenarioLaunchConfig::default();
        off.config_overlay
            .set(RoleTarget::Fe, RoleFile::Config, "web-ui.enabled", "false");
        let mut peer = cx.launch_peer_cluster("switched-off", off)?;
        let checked = (|| {
            let port = peer.runtime().fe_http_port;
            verify_closed(&Browser::plain(port, deadline)?)?;
            submit(port, deadline, &cx.scenario_root().join("off-http"), false).map(drop)
        })();
        let stopped = peer.shutdown();
        checked.and(stopped)?;
        cx.action("The switch closes the UI of the same installation");

        cx.handle()
            .restart_fe_with_after_exit_hook(&mut || Ok(fs::remove_dir_all(&root)?))?;
        ensure!(preview(cx)? == "false", "preview kept a removed UI");
        verify_closed(&browser)?;
        query(cx, "removed", false)?;
        cx.action("Removing the files and restarting restores the original routes and links");
        Ok(())
    }
}

/// Run one distributed statement. Every page must carry the expected link.
fn query(cx: &ScenarioContext, step: &str, web_ui: bool) -> Result<String> {
    let root = cx.scenario_root().join(step);
    submit(cx.trino_port(), cx.deadline(), &root, web_ui)
}

fn submit(port: u16, deadline: Instant, root: &Path, web_ui: bool) -> Result<String> {
    let mut actor = TrinoClient::new(port, "viewer", deadline, root)?;
    if web_ui {
        actor = actor.expecting_web_ui_links();
    }
    let sql = "SELECT count(*) FROM TABLE(sequence(1, 100000)) WHERE sequential_number % 2 = 0";
    let pages = actor.execute(sql)?;
    let id = pages[0].json()?["id"]
        .as_str()
        .context("a query without an ID")?
        .to_owned();
    let mut rows = Vec::new();
    for page in &pages {
        let body = page.assert_success()?;
        ensure!(
            body["infoUri"] == actor.info_uri(&id),
            "a page links elsewhere: {}",
            body["infoUri"]
        );
        rows.extend(body["data"].as_array().cloned().unwrap_or_default());
    }
    ensure!(
        rows == [serde_json::json!([50000])],
        "unexpected rows {rows:?}"
    );
    let details = actor.bind_query_details(&pages[0])?;
    ensure!(details.read(None)?.json()?["queryId"] == id);
    Ok(id)
}

/// What preparation decides for the running coordinator's own directory.
fn preview(cx: &mut ScenarioContext) -> Result<String> {
    let deadline = cx.deadline();
    let (fe, _) = cx.process_launch_identities();
    let etc = fe
        .ready
        .as_ref()
        .context("the coordinator did not report its directory")?
        .etc_dir
        .clone();
    let mut command = ManagedCommand::new(cx.server_binary());
    command
        .args(["run", "--etc-dir"])
        .arg(&etc)
        .args(["--print-config", "--format", "json"])
        // The role file refers to the launch secret. A preview joins nothing.
        .env(
            "NOVAROCKS_SYSTEM_RPC_TRUST_SECRET",
            "preview-only-not-a-shared-deployment",
        );
    command.observe_group_exit_until(deadline);
    let run = capture_command_until(
        command,
        tempfile::tempfile()?,
        tempfile::tempfile()?,
        deadline,
    )?;
    let clean = run.group_exit_observed() && !run.timed_out && run.failures.is_empty();
    let output = run.output.clone();
    run.release_diagnostics()?;
    ensure!(clean && output.status.success(), "preview was rejected");
    let report: Value = serde_json::from_slice(&output.stdout)?;
    let row = report["roles"][0]["properties"]
        .as_array()
        .context("preview without properties")?
        .iter()
        .find(|row| row["key"] == "web-ui.enabled")
        .context("preview without the UI decision")?;
    let value = row["value"]["text"]
        .as_str()
        .with_context(|| format!("unexpected UI decision {row}"))?;
    Ok(value.to_owned())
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

fn verify_files(browser: &Browser, files: &BTreeMap<String, Vec<u8>>) -> Result<()> {
    for (path, body) in files {
        let entry = path == "index.html";
        let public = if entry {
            "/ui/".into()
        } else {
            format!("/ui/{path}")
        };
        let reply = browser.expect(&public, 200)?;
        ensure!(reply.body == *body, "{path} differs from the package");
        let kind = reply.header("content-type");
        let kind = kind.split(';').next().unwrap_or_default();
        let expected: &[&str] = match path.rsplit('.').next().unwrap_or_default() {
            "html" => &["text/html"],
            "js" => &["text/javascript", "application/javascript"],
            "css" => &["text/css"],
            "ttf" => &["font/ttf"],
            "woff2" => &["font/woff2"],
            "ico" => &["image/x-icon", "image/vnd.microsoft.icon"],
            other => anyhow::bail!("the package holds an unknown {other} file"),
        };
        ensure!(expected.contains(&kind), "{path} is served as {kind}");
        ensure!(
            (reply.header("cache-control") == "no-cache") == entry,
            "{path} has cache policy {:?}",
            reply.header("cache-control")
        );
    }
    Ok(())
}

fn verify_policies(browser: &Browser) -> Result<()> {
    for path in ["/", "/ui"] {
        let moved = browser.expect(path, 303)?;
        ensure!(moved.header("location") == format!("{}/ui/", browser.origin));
    }
    for (path, status) in [
        ("/ui/auth/info", 200),
        ("/ui/api/query", 401),
        ("/ui/api/stats", 401),
        ("/ui/api/missing", 404),
    ] {
        let reply = browser.expect(path, status)?;
        ensure!(reply.header("cache-control") == "no-store", "{path}");
    }
    browser.expect("/ui/assets/missing.js", 404)?;
    browser.expect("/ui/missing", 404)?;
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
