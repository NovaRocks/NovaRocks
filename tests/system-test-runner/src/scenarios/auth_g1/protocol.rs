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

//! Check addresses, authenticated identity and execution separately.
use super::*;
use reqwest::Method;
use std::{collections::BTreeSet, os::unix::net::UnixStream};

pub(super) fn client(
    cx: &ScenarioContext,
    mode: Mode,
    dir: &Path,
    user: &str,
) -> Result<TrinoClient> {
    let port = cx.trino_port();
    let evidence = cx.scenario_root().join(format!("protocol-{user}"));
    if matches!(mode, Mode::Direct | Mode::Query) {
        let https = cx
            .process_launch_identities()
            .0
            .ready
            .as_ref()
            .and_then(|r| r.https_port)
            .context("no bound primary HTTPS port")?;
        let client = TrinoClient::at_origin(
            &format!("https://auth.test:{https}"),
            user,
            cx.deadline(),
            &evidence,
            Some((
                &fs::read(dir.join("ca.pem"))?,
                ([127, 0, 0, 1], https).into(),
            )),
        )?;
        return authenticated(client, user, dir);
    }
    let client = TrinoClient::new(port, user, cx.deadline(), &evidence)?;
    if mode == Mode::Proxy {
        return authenticated(client, user, dir)?.into_trusted_edge();
    }
    Ok(client)
}

fn authenticated(actor: TrinoClient, user: &str, dir: &Path) -> Result<TrinoClient> {
    let password = fs::read_to_string(dir.join("password"))?;
    let basic = STANDARD.encode(format!("{user}:{password}"));
    Ok(actor.with_session(&[("authorization", &format!("Basic {basic}"))]))
}

fn counts(cx: &mut ScenarioContext) -> Result<Vec<f64>> {
    (0..3)
        .map(|i| cx.handle().worker_task_execution_tasks_created(i))
        .collect()
}

fn roster(cx: &mut ScenarioContext) -> Result<BTreeSet<String>> {
    cx.handle()
        .coordinator_worker_topology()?
        .into_iter()
        .filter(|r| r.is_eligible_live())
        .map(|r| {
            ensure!(r.process_id.as_deref() == Some(r.last_announcer_process_id.as_str()));
            Ok(r.last_announcer_process_id)
        })
        .collect()
}

fn observe(
    cx: &mut ScenarioContext,
    actor: &TrinoClient,
    ids: &[String],
    first: usize,
) -> Result<()> {
    let expected = ids[first..].iter().cloned().collect();
    while roster(cx)? != expected {
        cx.remaining("wait for exact eligible worker processes")?;
        std::thread::sleep(Duration::from_millis(200));
    }
    let before = counts(cx)?;
    loop {
        let pages = actor.execute("SELECT SUM(sequential_number) FROM TABLE(sequence(1, 100))")?;
        let values = pages
            .iter()
            .map(|p| p.assert_success())
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            values
                .iter()
                .any(|v| v["data"] == json!([[5050]]) || v["data"] == json!([["5050"]]))
        );
        let after = counts(cx)?;
        if first == 1 {
            ensure!(before[0] == after[0], "expired worker admitted a new Task");
        }
        if (first..3).all(|i| after[i] > before[i]) {
            ensure!(roster(cx)? == expected);
            cx.action(format!(
                "eligible worker IDs {expected:?}, Task counters {before:?} to {after:?}"
            ));
            break;
        }
        cx.remaining("observe actual Task placement")?;
    }
    Ok(())
}

pub(super) fn placement(
    cx: &mut ScenarioContext,
    actor: &TrinoClient,
    held: UnixStream,
) -> Result<()> {
    let ids = cx
        .handle()
        .launched_worker_topology()?
        .into_iter()
        .map(|r| r.last_announcer_process_id)
        .collect::<Vec<_>>();
    ensure!(ids.len() == 3);
    observe(cx, actor, &ids, 0)?;
    let pending = actor.submit("SELECT current_user")?;
    let link = pending.next_uri()?.context("pending query has no cursor")?;
    observe(cx, actor, &ids, 1)?;
    ensure!(actor.request(Method::HEAD, &link, None, &[])?.status == 200);
    let mut link = Some(link);
    let mut users = vec![];
    while let Some(uri) = link {
        let page = actor.get(&uri)?;
        if let Some(data) = page.assert_success()?["data"].as_array() {
            users.extend(data.iter().cloned());
        }
        link = page.next_uri()?;
    }
    ensure!(
        users == vec![json!(["alice"])],
        "pending query lost at expiry"
    );
    drop(held);
    observe(cx, actor, &ids, 0)
}

const IDENTITY: &str = "SELECT current_user, current_groups()";
fn identity(actor: &TrinoClient, group: &str) -> Result<()> {
    let pages = actor.execute(IDENTITY)?;
    let values = pages
        .iter()
        .map(|p| p.assert_success())
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        values
            .iter()
            .any(|v| v["data"] == json!([["alice", [group]]])),
        "incorrect user or group"
    );
    Ok(())
}

pub(super) fn exercise(
    cx: &mut ScenarioContext,
    actor: &TrinoClient,
    dir: &Path,
    mode: Mode,
) -> Result<()> {
    let mut nodes = vec![];
    for page in actor.execute("SELECT coordinator, http_uri FROM system.runtime.nodes")? {
        if let Some(data) = page.assert_success()?["data"].as_array() {
            nodes.extend(data.iter().cloned());
        }
    }
    let ready = cx
        .process_launch_identities()
        .0
        .ready
        .as_ref()
        .context("missing FE READY")?;
    let (scheme, port) = match mode {
        Mode::Direct => ("https", ready.https_port),
        _ => ("http", ready.http_port),
    };
    ensure!(
        nodes.len() == 4
            && nodes
                .iter()
                .filter(|row| **row == json!([false, null]))
                .count()
                == 3
    );
    let fe = nodes
        .iter()
        .find(|row| row[0] == true)
        .context("missing coordinator")?;
    let uri = reqwest::Url::parse(fe[1].as_str().context("missing FE URI")?)?;
    ensure!(uri.scheme() == scheme && uri.port() == port && port == Some(cx.trino_port()));
    cx.action(format!(
        "Verified FE node URI {uri} against READY and three null BE URIs"
    ));
    identity(actor, "analysts")?;
    let original = actor.submit(IDENTITY)?;
    let detail = actor.bind_query_details(&original)?;
    let first = original.next_uri()?.context("missing cursor")?;
    let other = client(cx, mode, dir, "bob")?;
    for suffix in ["", "?pruned=true"] {
        let response = other.get(&format!("{}{suffix}", detail.uri()))?;
        ensure!(
            response.status == 200 && response.json()?["queryId"] == detail.id(),
            "cross-user observation lost the original identity"
        );
    }
    let row = crate::scenarios::trino_protocol::query_observation::observe(&other, detail.id())?
        .context("missing active query")?;
    ensure!(row["user"] == "alice");
    fs::write(dir.join("next"), "operators:alice,bob,root\n")?;
    fs::rename(dir.join("next"), dir.join("groups"))?;
    std::thread::sleep(Duration::from_millis(1100));
    identity(actor, "operators")?;
    let read = if mode == Mode::Query {
        TrinoClient::new(
            cx.trino_port(),
            "bob",
            cx.deadline(),
            &cx.scenario_root().join("plain"),
        )?
    } else {
        other.clone()
    };
    let mut uri = Some(first);
    let mut rows = vec![];
    while let Some(link) = uri {
        ensure!(link.starts_with(&format!("{}/v1/statement/executing/", actor.base())));
        let fetch = link.replacen(actor.base(), read.base(), 1);
        ensure!(read.request(Method::HEAD, &fetch, None, &[])?.status == 200);
        let page = read.get(&fetch)?;
        let value = page.assert_success()?;
        if let Some(data) = value.get("data").and_then(Value::as_array) {
            ensure!(read.get(&fetch)?.body == page.body);
            rows.extend(data.iter().cloned());
        }
        uri = page.next_uri()?;
    }
    ensure!(
        rows == vec![json!(["alice", ["analysts"]])],
        "group refresh changed a pending statement"
    );
    let row = crate::scenarios::trino_protocol::query_observation::observe(&other, detail.id())?
        .context("missing historical query")?;
    ensure!(row["user"] == "alice");
    ensure!(other.get(detail.uri())?.status == 200);
    let pending = actor.submit("SELECT 1")?;
    let cursor = pending.next_uri()?.context("missing cancel URI")?;
    ensure!(other.delete(&cursor)?.status == 204);
    let missing = other.get(&format!(
        "{}/v1/query/20000101_000000_00000_aaaaa",
        other.base()
    ))?;
    ensure!(missing.status == 410);
    cx.action("verified cross-user full and pruned detail, group reload, replay and final page on the original public origin");
    Ok(())
}

pub(super) fn connector(
    cx: &mut ScenarioContext,
    actor: &TrinoClient,
    dir: &Path,
    selected: SelectedStatement,
) -> Result<()> {
    use novarocks_cluster_harness::TestClusterOwner;
    use novarocks_observation_markers::ICEBERG_OPERATION_IDENTITY;
    use sha2::{Digest, Sha256};

    let replace = |group: &str| -> Result<()> {
        fs::write(dir.join("next"), format!("{group}:alice,bob,root\n"))?;
        fs::rename(dir.join("next"), dir.join("groups"))?;
        std::thread::sleep(Duration::from_millis(1100));
        identity(actor, group)
    };
    replace("analysts")?;
    // Lose only the acknowledgement of the original, already installed
    // NodeExecution. The statement must finish once, without another POST.
    let dropped = novarocks_observation_markers::NODE_EXECUTION_HEADER_ACK_DROPPED;
    let initial = cx.handle().be_log_count(REPLAY_WORKER, dropped)?;
    let baseline = crate::scenarios::connector::resource_baseline(cx)?;
    let insert = actor.submit(&selected.sql)?;
    let cursor = insert
        .next_uri()?
        .context("missing connector statement cursor")?;
    let query = actor.bind_query_details(&insert)?;
    let observation = match selected.arm_client_query(cx, query.id(), &selected.sql) {
        Ok(observation) => observation,
        Err(error) => {
            let cleanup = actor.delete(&cursor).and_then(|reply| {
                ensure!(reply.status == 204, "could not release unstarted INSERT");
                Ok(())
            });
            return crate::scenarios::connector::with_cleanup(Err(error), cleanup);
        }
    };
    let deadline = cx.deadline();
    let delivery = (|| -> Result<()> {
        replace("operators")?;
        let mut next = Some(cursor);
        while let Some(link) = next {
            let page = actor.get(&link)?;
            page.assert_success()?;
            next = page.next_uri()?;
        }
        cx.handle()
            .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
        Ok(())
    })();
    let cleanup = cx
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    crate::scenarios::connector::with_cleanup(delivery, cleanup)?;
    ensure!(
        cx.handle()
            .be_log_count(REPLAY_WORKER, dropped)?
            .checked_sub(initial)
            == Some(1),
        "selected worker did not lose exactly one applied creation header acknowledgement"
    );
    crate::scenarios::connector::await_resource_convergence(
        cx,
        &baseline,
        "original connector statement after creation header replay",
    )?;
    cx.action(format!("{} completed after one applied creation header acknowledgement was dropped on BE[{REPLAY_WORKER}]", query.id()));
    let mut rows = vec![];
    for page in actor.execute("SELECT v FROM role_authority.role_identity.data ORDER BY v")? {
        if let Some(data) = page.assert_success()?.get("data").and_then(Value::as_array) {
            rows.extend(data.iter().cloned());
        }
    }
    ensure!(rows == vec![json!([7]), json!([11]), json!([19]), json!([31])]);
    let marker = |phase: &str, group: &str| {
        let mut hash = Sha256::new();
        for item in ["alice", group] {
            hash.update((item.len() as u64).to_be_bytes());
            hash.update(item.as_bytes());
        }
        format!(
            "{ICEBERG_OPERATION_IDENTITY} phase={phase} digest={:x}",
            hash.finalize()
        )
    };
    let fe = cx.handle().fe_log_contents()?;
    for phase in [
        "publication_enter",
        "publication_finalization",
        "publication_dispatch_exit",
        "publication_settle_exit",
        "publication_cleanup",
    ] {
        ensure!(
            fe.contains(&marker(phase, "analysts")),
            "missing original FE identity at {phase}"
        );
    }
    ensure!(
        fe.contains(&marker("planning", "operators")),
        "missing new FE planning identity"
    );
    for (phase, group) in [
        ("scan", "analysts"),
        ("writer", "analysts"),
        ("scan", "operators"),
    ] {
        let mut matching = vec![];
        for index in 0..3 {
            if cx
                .handle()
                .be_log_contents(index)?
                .contains(&marker(phase, group))
            {
                matching.push(index);
            }
        }
        ensure!(!matching.is_empty(), "no matching SPI identity at {phase}");
        cx.action(format!(
            "Iceberg {phase} observed alice with {group} on workers {matching:?}"
        ));
    }
    // Do not select the oversized group into the result. It travels only as
    // the original statement subject on Establish, independent of result bytes.
    let before = roster(cx)?;
    let baseline = counts(cx)?;
    fs::write(
        dir.join("next"),
        format!("{}:alice\noperators:bob,root\n", "g".repeat(REQUEST_BYTES)),
    )?;
    fs::rename(dir.join("next"), dir.join("groups"))?;
    std::thread::sleep(Duration::from_millis(1100));
    let sql = "SELECT SUM(sequential_number) FROM TABLE(sequence(1, 100))";
    let pages = actor.execute(sql)?;
    let last = pages.last().context("missing refusal")?;
    let failure = crate::scenarios::trino_protocol::require_error(
        last,
        (
            131072,
            "GENERIC_INSUFFICIENT_RESOURCES",
            "INSUFFICIENT_RESOURCES",
        ),
    )?;
    ensure!(
        failure["error"]["message"]
            .as_str()
            .is_some_and(|reason| reason.contains("task protocol capacity"))
    );
    ensure!(counts(cx)? == baseline && roster(cx)? == before);
    replace("operators")?;
    let mut rows = Vec::new();
    for page in actor.execute(sql)? {
        if let Some(data) = page.assert_success()?["data"].as_array() {
            rows.extend(data.iter().cloned());
        }
    }
    ensure!(rows == vec![json!([5050])] || rows == vec![json!(["5050"])]);
    ensure!(roster(cx)? == before);
    cx.action("Oversized creation header refused without Task creation, then original workers served a new query");
    Ok(())
}

pub(in crate::scenarios) fn settings(actor: &TrinoClient, forced: bool) -> Result<()> {
    use crate::scenarios::trino_protocol::{assert_raw_query_size, require_session_property};
    for (property, expected) in [
        ("query_max_run_time", "45.00s"),
        ("max_recursion_depth", "3"),
    ] {
        require_session_property(actor, property, expected, expected)?;
    }
    let mut sql = "SELECT 1 /*𐐀*/".to_string();
    sql.push_str(&" ".repeat(4096 - sql.encode_utf16().count()));
    assert_raw_query_size(actor, &sql, false)?;
    sql.push(' ');
    assert_raw_query_size(actor, &sql, true)?;
    let header = actor.with_session(&[("x-trino-time-zone", "Europe/Paris")]);
    let session = header.with_session(&[("x-trino-session", "time_zone_id=America%2FLos_Angeles")]);
    for (client, zone) in [
        (actor, "Asia/Tokyo"),
        (&header, "Europe/Paris"),
        (&session, "America/Los_Angeles"),
    ] {
        let expected = if forced { "Asia/Shanghai" } else { zone };
        let pages = client.execute("SELECT TIMESTAMP '2024-01-01 00:00:00' AT LOCAL")?;
        let mut rows = vec![];
        for page in pages {
            if let Some(data) = page.assert_success()?["data"].as_array() {
                rows.extend(data.iter().cloned());
            }
        }
        ensure!(
            rows == vec![json!([format!("2024-01-01 00:00:00 {expected}")])],
            "unexpected session time zone {rows:?}"
        );
    }
    Ok(())
}

/// Each spelling starts from the same role template, including process and
/// topology barriers, so no previous authentication snapshot can be reused.
pub(super) fn listener_matrix(cx: &mut ScenarioContext, dir: &Path) -> Result<()> {
    for (name, method, explicit, plain) in [
        ("https-only", None, None, None),
        ("both", None, None, Some(200)),
        ("lower", Some("insecure"), None, Some(200)),
        ("upper", Some("INSECURE"), None, Some(403)),
        ("password", Some("PASSWORD"), None, Some(403)),
        ("override", Some("PASSWORD"), Some("true"), Some(200)),
    ] {
        let rpc_trust_fixture = if plain.is_none() {
            RpcTrustFixture::automatic_encoded_ip().with_primary(PrimaryFixture::AutomaticHttps {
                password_file: None,
            })
        } else {
            RpcTrustFixture::plaintext_ip().with_primary(PrimaryFixture::Dual)
        };
        let mut launch = ScenarioLaunchConfig {
            rpc_trust_fixture,
            ..ScenarioLaunchConfig::default()
        };
        for target in [RoleTarget::Fe, RoleTarget::AllBe] {
            let config = &mut launch.config_overlay;
            if name == "both" && target == RoleTarget::Fe {
                config.set(
                    target,
                    RoleFile::Config,
                    "internal-communication.https.required",
                    "true",
                );
                config.set(
                    target,
                    RoleFile::Config,
                    "http-server.process-forwarded",
                    "IGNORE",
                );
            }
            config.set(
                target,
                RoleFile::Config,
                "http-server.https.enabled",
                "true",
            );
            config.set(
                target,
                RoleFile::Config,
                "http-server.https.keystore.path",
                dir.join("server.pem").display().to_string(),
            );
            config.set(
                target,
                RoleFile::GroupProvider,
                "group-provider.name",
                "file",
            );
            config.set(
                target,
                RoleFile::GroupProvider,
                "file.group-file",
                dir.join("groups").display().to_string(),
            );
            if plain.is_none() {
                config.set(
                    target,
                    RoleFile::Config,
                    "http-server.http.enabled",
                    "false",
                );
                config.set(
                    target,
                    RoleFile::Config,
                    "internal-communication.https.required",
                    "true",
                );
            } else {
                config.set(target, RoleFile::Config, "http-server.https.port", "0");
                config.set(
                    target,
                    RoleFile::Config,
                    "management.user",
                    "novarocks-test",
                );
                if name == "override" {
                    config.set(
                        target,
                        RoleFile::Config,
                        "management.user.https-enabled",
                        "true",
                    );
                }
            }
            if let Some(method) = method {
                config.set(
                    target,
                    RoleFile::Config,
                    "http-server.authentication.type",
                    method,
                );
                if method == "PASSWORD" {
                    config.set(
                        target,
                        RoleFile::PasswordAuthenticator,
                        "password-authenticator.name",
                        "file",
                    );
                    config.set(
                        target,
                        RoleFile::PasswordAuthenticator,
                        "file.password-file",
                        dir.join("passwords").display().to_string(),
                    );
                }
            }
            if let Some(value) = explicit {
                config.set(
                    target,
                    RoleFile::Config,
                    "http-server.authentication.allow-insecure-over-http",
                    value,
                );
            }
        }
        let mut peer = cx.launch_peer_cluster(name, launch)?;
        let check = (|| -> Result<()> {
            let (fe, be) = peer.process_launch_identities();
            let ready = fe.ready.as_ref().context("FE omitted READY")?;
            let port = ready.https_port.context("FE omitted HTTPS")?;
            ensure!(be.len() == 3 && peer.launched_worker_topology()?.len() == 3);
            let root = cx.scenario_root().join(name);
            fs::write(
                root.join("bound.json"),
                serde_json::to_vec_pretty(&(fe, be))?,
            )?;
            let secure = TrinoClient::at_origin(
                &format!("https://auth.test:{port}"),
                "alice",
                cx.deadline(),
                &root.join("secure"),
                Some((
                    &fs::read(dir.join("ca.pem"))?,
                    ([127, 0, 0, 1], port).into(),
                )),
            )?;
            let secure = if method == Some("PASSWORD") {
                ensure!(secure.submit(IDENTITY)?.status == 401);
                authenticated(secure, "alice", dir)?
            } else {
                secure
            };
            identity(&secure, "operators")?;
            if name == "both" {
                let mut rows = Vec::new();
                for page in
                    secure.execute("SELECT http_uri FROM system.runtime.nodes WHERE coordinator")?
                {
                    if let Some(data) = page.assert_success()?["data"].as_array() {
                        rows.extend(data.iter().cloned());
                    }
                }
                ensure!(rows.len() == 1);
                let uri = reqwest::Url::parse(
                    rows[0][0]
                        .as_str()
                        .context("missing advertised HTTPS URI")?,
                )?;
                ensure!(uri.scheme() == "https" && uri.port() == Some(port));
            }
            if let Some(status) = plain {
                let port = ready.http_port.context("FE omitted HTTP")?;
                let client = TrinoClient::new(port, "alice", cx.deadline(), &root.join("plain"))?;
                if name == "both" {
                    let ignored = client.with_session(&[
                        ("x-forwarded-host", "ignored.test"),
                        ("x-forwarded-proto", "https"),
                        ("x-forwarded-prefix", "/foreign"),
                    ]);
                    let page = ignored.submit(IDENTITY)?;
                    let cursor = page.next_uri()?.context("missing ignored-header cursor")?;
                    ensure!(cursor.starts_with(&format!("{}/v1/statement/", client.base())));
                    ensure!(client.delete(&cursor)?.status == 204);
                }
                ensure!(
                    client
                        .head(&format!("{}/v1/statement", client.base()))?
                        .status
                        == status
                );
                let anonymous = reqwest::blocking::Client::builder()
                    .no_proxy()
                    .timeout(cx.remaining("check fixed management user")?)
                    .build()?;
                ensure!(
                    anonymous
                        .get(format!("{}/metrics", client.base()))
                        .send()?
                        .status()
                        == 200
                );
                ensure!(
                    client.get(&format!("{}/metrics", client.base()))?.status == 403,
                    "fixed management user accepted another requested identity"
                );
                if method == Some("PASSWORD") {
                    let metrics = reqwest::blocking::Client::builder()
                        .no_proxy()
                        .timeout(cx.remaining("check HTTPS management")?)
                        .tls_built_in_root_certs(false)
                        .add_root_certificate(reqwest::Certificate::from_pem(&fs::read(
                            dir.join("ca.pem"),
                        )?)?)
                        .resolve(
                            "auth.test",
                            ([127, 0, 0, 1], ready.https_port.unwrap()).into(),
                        )
                        .build()?
                        .get(format!("{}/metrics", secure.base()))
                        .send()?;
                    ensure!(metrics.status() == if name == "override" { 200 } else { 401 });
                }
                if status == 200 {
                    identity(&client, "operators")?;
                } else {
                    ensure!(client.submit(IDENTITY)?.status == 403);
                    let post = secure.submit(IDENTITY)?;
                    let details = secure.bind_query_details(&post)?;
                    ensure!(
                        client
                            .get(&details.uri().replacen(secure.base(), client.base(), 1))?
                            .status
                            == 403
                    );
                    let mut next = post.next_uri()?;
                    let mut delivered = false;
                    while let Some(url) = next {
                        ensure!(url.starts_with(secure.base()));
                        let link = url.replacen(secure.base(), client.base(), 1);
                        ensure!(client.head(&link)?.status == 200);
                        let page = client.get(&link)?;
                        delivered |=
                            page.assert_success()?["data"] == json!([["alice", ["operators"]]]);
                        next = page.next_uri()?;
                    }
                    ensure!(delivered);
                }
            } else {
                ensure!(ready.http_port.is_none());
            }
            Ok(())
        })();
        let cleanup = peer.shutdown();
        cleanup.context("release primary listener matrix peer")?;
        check.with_context(|| format!("listener matrix {name}"))?;
        cx.action(format!("checked {name} FE and three workers, HTTP HEAD expectation {plain:?}, HTTPS identity and peer exit"));
    }
    Ok(())
}

/// Use both transports to manage an original query and distinguish a retired
/// history entry from an unauthenticated detail lookup.
pub(super) fn query_control(
    cx: &mut ScenarioContext,
    alice: &TrinoClient,
    dir: &Path,
) -> Result<()> {
    use crate::scenarios::trino_protocol::require_error;
    let bob = client(cx, Mode::Query, dir, "bob")?;
    let plain = |user: &str| {
        TrinoClient::new(
            cx.trino_port(),
            user,
            cx.deadline(),
            &cx.scenario_root().join(format!("control-{user}")),
        )
    };
    let plain_alice = plain("alice")?;
    let plain_bob = plain("bob")?;
    let anonymous = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(cx.remaining("read details without authentication")?)
        .build()?;
    let denied = alice
        .with_session(&[("x-trino-original-user", "bob")])
        .submit("SELECT 1")?;
    require_error(&denied, (4, "PERMISSION_DENIED", "USER_ERROR"))?;
    ensure!(denied.next_uri()?.is_none());
    for (owner, manager) in [(alice, &plain_bob), (&plain_alice, &bob)] {
        let submitted = owner.submit("SELECT sleep(30)")?;
        let detail = owner.bind_query_details(&submitted)?;
        let cursor = submitted.next_uri()?.context("missing pending cursor")?;
        let lookup = detail.uri().replacen(owner.base(), manager.base(), 1);
        let bare = detail.uri().replacen(owner.base(), plain_alice.base(), 1);
        ensure!(anonymous.get(bare).send()?.status() == 401);
        let running = owner.get(&cursor)?;
        running.assert_success()?;
        let next = running.next_uri()?.context("missing active cursor")?;
        crate::scenarios::trino_protocol::await_running(&detail)?;
        for suffix in ["", "?pruned=true"] {
            let state = manager.get(&format!("{lookup}{suffix}"))?.json()?;
            ensure!(state["queryId"] == detail.id() && state["state"] == "RUNNING");
        }
        for page in manager.execute(&format!(
            "CALL system.runtime.kill_query(query_id => '{}', message => 'G1 cancellation')",
            detail.id()
        ))? {
            page.assert_success()?;
        }
        let killed = owner.get(&next)?;
        let terminal = require_error(&killed, (38, "ADMINISTRATIVELY_KILLED", "USER_ERROR"))?;
        ensure!(
            terminal["error"]["message"] == "Query killed by user 'bob'. Message: G1 cancellation"
        );
        ensure!(owner.get(&next)?.body == killed.body);
        let retired = manager.get(&lookup)?;
        ensure!(retired.status == 200 && retired.json()?["state"] == "FAILED");
        loop {
            cx.remaining("wait for original history retirement")?;
            match manager.get(&lookup)?.status {
                410 => break,
                200 => std::thread::sleep(Duration::from_millis(250)),
                status => anyhow::bail!("unexpected query history response {status}"),
            }
        }
    }
    cx.action("Verified active and pruned details, cross-transport kill receipts, replay, and actual history expiry");
    Ok(())
}
