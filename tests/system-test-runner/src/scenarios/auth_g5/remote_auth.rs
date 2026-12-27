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

//! Independent deployments, with no test-session grants or private refresh triggers.
use super::{
    clients::{BOTH, dual, peer, roster},
    deployment::Deployment,
};
use crate::{
    actors::{
        auth_sources::{Algorithm, BASE, Directory, Issuer, SigningKey, TlsFixture},
        trino_protocol::TrinoClient,
    },
    scenario::{ScenarioContext, ScenarioEnv, ScenarioLaunchConfig},
};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use novarocks_cluster_harness::{
    CrossProcessCluster, PrimaryFixture, RoleFile, RoleTarget, RpcTrustFixture, TestClusterOwner,
    resource_registration::register,
};
use reqwest::{Certificate, blocking::Client};
use serde_json::{Value, json};
use std::{
    fs,
    thread::sleep,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const ROLES: [RoleTarget; 4] = [
    RoleTarget::Fe,
    RoleTarget::Be(0),
    RoleTarget::Be(1),
    RoleTarget::Be(2),
];
const NAMES: [&str; 4] = ["fe", "be0", "be1", "be2"];

pub(super) fn bind(inspect: &mut dyn FnMut(&str) -> Result<(String, String)>) -> Result<Value> {
    let input = ScenarioEnv::required_file(
        "NOVA_AUTH_LDAP_RESULT",
        "Provisioned OpenLDAP image receipt",
    );
    let receipt: Value = serde_json::from_slice(&fs::read(input.read()?)?)?;
    let image = receipt["images"]["ldap"]["image_id"]
        .as_str()
        .context("missing OpenLDAP image ID")?;
    ensure!(
        image.strip_prefix("sha256:").is_some_and(|s| s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())),
        "invalid LDAP image identity"
    );
    let (id, platform) = inspect(image)?;
    ensure!(image == id, "OpenLDAP image changed");
    let sequence = match std::env::var_os("NOVA_AUTH_G5_JWKS_SEQUENCE") {
        Some(value) => value
            .into_string()
            .map_err(|_| anyhow::anyhow!("invalid JWKS sequence"))?,
        None => "initial".into(),
    };
    ensure!(
        matches!(sequence.as_str(), "initial" | "loss-and-removal"),
        "invalid JWKS sequence"
    );
    Ok(json!({"ldap":id,"platform":platform,"sequence":sequence}))
}

fn clients(d: &Deployment, name: &str, end: Instant) -> Result<()> {
    let network = format!("nr-auth-g5-{}", uuid::Uuid::now_v7().simple());
    let mut registration = register(
        &d.root,
        "auth-g5-official",
        &network,
        "Temporary CLI and JDBC containers",
    )?;
    let result = d.invoke("official.py", &[name, &network], end);
    let cleanup = d.invoke(
        "official.py",
        &["cleanup", &network],
        Instant::now() + Duration::from_secs(60),
    );
    registration.settle(&cleanup)?;
    cleanup?;
    result
}

fn listeners(cx: &mut ScenarioContext, d: &Deployment) -> Result<()> {
    let end = cx.deadline();
    let counts = |c: &CrossProcessCluster| {
        (0..3)
            .map(|i| c.worker_task_execution_tasks_created(i))
            .collect::<Result<Vec<_>>>()
    };
    let before = counts(cx.handle())?;
    clients(d, "primary", end)?;
    roster(cx.handle())?;
    let after = counts(cx.handle())?;
    ensure!(
        after.iter().zip(&before).all(|(a, b)| a > b),
        "not all workers executed tasks"
    );
    cx.action(format!("Protected CLI, JDBC and public/node TLS identities, worker task counts {before:?} to {after:?}"));
    for plain in [true, false] {
        let name = if plain { "http" } else { "named" };
        let mut cfg = d.launch()?;
        cfg.rpc_trust_fixture = if plain {
            RpcTrustFixture::plaintext_ip().with_primary(PrimaryFixture::NamedHttp {
                user: "monitor".into(),
            })
        } else {
            RpcTrustFixture::automatic_encoded_ip().with_primary(PrimaryFixture::NamedHttps {
                user: "monitor".into(),
            })
        };
        for role in BOTH {
            let overlay = &mut cfg.config_overlay;
            overlay.delete(role, RoleFile::Config, "http-server.authentication.type");
            if plain {
                for key in [
                    "http-server.authentication.allow-insecure-over-http",
                    "http-server.https.port",
                    "http-server.https.keystore.path",
                    "internal-communication.https.required",
                ] {
                    overlay.delete(role, RoleFile::Config, key);
                }
                overlay.set(role, RoleFile::Config, "http-server.https.enabled", "false");
                overlay.set(role, RoleFile::Config, "http-server.http.enabled", "true");
            }
        }
        peer(cx, d, name, cfg, |cluster| {
            clients(d, name, end)?;
            roster(cluster)
        })?;
    }
    for (name, allow, idle) in [("mixed", Some(true), "2s"), ("closed", None, "0s")] {
        let mut cfg = dual(d, allow)?;
        cfg.child_environment
            .fe
            .insert("TZ".into(), "Asia/Tokyo".into());
        for (key, value) in [
            ("query.max-length", "4096"),
            ("query.client.timeout", "40s"),
            ("http-server.net.max-idle-time", idle),
        ] {
            cfg.config_overlay
                .set(RoleTarget::Fe, RoleFile::Config, key, value);
        }
        if allow.is_none() {
            // This deployment rotates its own credentials. The original cluster
            // and its management checks continue to read the initial files.
            for (name, key) in [("passwords", "NR_PASSWORDS"), ("groups", "NR_GROUPS")] {
                let local = d.private.join(format!("closed-{name}"));
                fs::copy(d.private.join(name), &local)?;
                for env in [&mut cfg.child_environment.fe, &mut cfg.child_environment.be] {
                    env.insert(key.into(), local.display().to_string());
                }
            }
            for role in BOTH {
                for file in [RoleFile::PasswordAuthenticator, RoleFile::GroupProvider] {
                    cfg.config_overlay
                        .set(role, file, "file.refresh-period", "1s");
                }
            }
            cfg.config_overlay.set(
                RoleTarget::Fe,
                RoleFile::Config,
                "sql.forced-session-time-zone",
                "Asia/Shanghai",
            );
        }
        peer(cx, d, name, cfg, |cluster| {
            clients(d, name, end)?;
            roster(cluster)
        })?;
    }
    cx.action("Checked cleartext and TLS self-report, dual PASSWORD listeners, authentication defaults, query size, time zones and network timeouts");
    Ok(())
}

struct Endpoints {
    client: Client,
    ports: Vec<u16>,
}

impl Endpoints {
    fn new(cluster: &CrossProcessCluster, end: Instant) -> Result<Self> {
        let (fe, be) = cluster.process_launch_identities();
        let ports = std::iter::once(fe)
            .chain(be)
            .map(|p| {
                p.ready
                    .as_ref()
                    .and_then(|r| r.https_port)
                    .context("HTTPS listener was not bound")
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(ports.len() == 4);
        let client = Client::builder()
            .no_proxy()
            .tls_built_in_root_certs(false)
            .add_root_certificate(Certificate::from_der(&cluster.automatic_http_root()?)?)
            .timeout(end.saturating_duration_since(Instant::now()))
            .build()?;
        Ok(Self { ports, client })
    }

    fn probe(&self, index: usize, auth: &str, expected: u16) -> Result<()> {
        let response = self
            .client
            .get(format!("https://127.0.0.1:{}/metrics", self.ports[index]))
            .header("Authorization", auth)
            .send()?;
        ensure!(
            response.status() == expected,
            "expected {expected} for {} metrics, received {}",
            NAMES[index],
            response.status()
        );
        if expected == 401 {
            let challenge = if auth.starts_with("Basic ") {
                "Basic"
            } else {
                "Bearer"
            };
            ensure!(
                response
                    .headers()
                    .get("www-authenticate")
                    .and_then(|v| v.to_str().ok())
                    .is_some_and(|s| s.starts_with(challenge)),
                "missing {challenge} challenge"
            );
        }
        response.bytes()?;
        Ok(())
    }

    fn query(&self, d: &Deployment, label: &str, auth: &str, end: Instant) -> Result<TrinoClient> {
        let port = self.ports[0];
        let actor = TrinoClient::at_origin(
            &format!("https://auth.test:{port}"),
            "alice",
            end,
            &d.root.join(label),
            Some((
                &fs::read(d.private.join("ca.pem"))?,
                ([127, 0, 0, 1], port).into(),
            )),
        )?
        .with_status_only_evidence()
        .with_session(&[("authorization", auth)]);
        let pages = actor.execute("SELECT current_user, current_groups()")?;
        let mut rows = vec![];
        for page in &pages {
            if let Some(data) = page.assert_success()?["data"].as_array() {
                rows.extend(data.iter().cloned());
            }
        }
        ensure!(
            rows == [json!(["alice", ["analysts"]])],
            "unexpected effective identity"
        );
        actor
            .bind_query_details(&pages[0])?
            .read(None)?
            .assert_success()?;
        Ok(actor)
    }
}

fn directory(cx: &ScenarioContext, d: &Deployment, tls: &TlsFixture, image: &str) -> Result<()> {
    let end = cx.deadline();
    let file = |name: &str| d.private.join(name).display().to_string();
    let password = fs::read_to_string(d.private.join("alice.password"))?;
    let mut db = Directory::start(&d.root, image, &password, end)?;
    let mut proxy = match db.proxy(Some(tls), true) {
        Ok(proxy) => proxy,
        Err(error) => {
            db.close()?;
            return Err(error);
        }
    };
    let result = (|| {
        let mut cfg = d.launch()?;
        let direct = format!("ldap.user-bind-pattern=uid=${{USER}},{BASE}");
        let service = format!("ldap.bind-dn=uid=service,{BASE}\nldap.bind-password={password}");
        // Only the monitor can use the file plugin before LDAPS. The service-mode
        // worker has a second plugin to distinguish rejection from source failure.
        let monitor = fs::read_to_string(d.private.join("passwords"))?
            .lines()
            .find(|line| line.starts_with("monitor:"))
            .context("missing monitor")?
            .to_string();
        fs::write(file("monitor.db"), format!("{monitor}\n"))?;
        for (name, source) in [
            ("monitor.plugin", "monitor.db"),
            ("users.plugin", "passwords"),
        ] {
            fs::write(
                file(name),
                format!(
                    "password-authenticator.name=file\nfile.password-file={}\n",
                    file(source)
                ),
            )?;
        }
        for (role, name) in ROLES.into_iter().zip(NAMES) {
            let mode = if name == "be0" || name == "be1" {
                &service
            } else {
                &direct
            };
            let ttl = if name == "fe" { "6s" } else { "0s" };
            let timeout = if name == "fe" { "1m" } else { "5s" };
            let plugin = file(&format!("{name}.ldap"));
            fs::write(
                &plugin,
                format!(
                    "password-authenticator.name=ldap\nldap.url={}\nldap.ssl.truststore.path={}\nldap.ssl.keystore.path={}\n{mode}\nldap.user-base-dn={BASE}\nldap.group-auth-pattern=(&(uid=${{USER}})(description=member))\nldap.cache-ttl={ttl}\nldap.timeout.connect={timeout}\nldap.timeout.read=2s\n",
                    proxy.url(),
                    file("sources/ca.pem"),
                    file("sources/client.pem")
                ),
            )?;
            let mut paths = vec![file("monitor.plugin"), plugin];
            if name == "be0" {
                paths.push(file("users.plugin"));
            }
            cfg.config_overlay.set(
                role,
                RoleFile::Config,
                "password-authenticator.config-files",
                paths.join(","),
            );
        }
        peer(cx, d, "directory", cfg, |cluster| {
            let http = Endpoints::new(cluster, end)?;
            let login = format!("Basic {}", STANDARD.encode(format!("alice:{password}")));
            // Alice is authenticated but has no system-information read privilege.
            for i in 0..4 {
                http.probe(i, &login, 403)?;
            }
            let actor = http.query(d, "ldap-identity", &login, end)?;
            // Start a fresh positive interval independent of earlier SQL.
            sleep(Duration::from_secs(7));
            let original = actor
                .submit("SELECT 1")?
                .next_uri()?
                .context("missing original cursor")?;
            db.set_member("alice", false, end)?;
            let hits = proxy.binds("alice");
            http.probe(0, &login, 403)?;
            ensure!(
                proxy.binds("alice") == hits,
                "unexpected bind during positive cache interval"
            );
            http.probe(3, &login, 401)?;
            sleep(Duration::from_secs(7));
            http.probe(0, &login, 401)?;
            db.set_member("alice", true, end)?;
            proxy.reject_bind(Some("service"));
            http.probe(1, &login, 403)?;
            http.probe(2, &login, 401)?;
            proxy.reject_bind(None);
            proxy.offline(true);
            http.probe(1, &login, 401)?;
            proxy.offline(false);
            let binds = proxy.binds("service");
            proxy.pause_bind(Some("service"));
            let start = Instant::now();
            http.probe(1, &login, 401)?;
            let bind_elapsed = start.elapsed();
            ensure!(
                bind_elapsed >= Duration::from_secs(5) && proxy.binds("service") == binds + 1,
                "missing directory bind timeout"
            );
            proxy.pause_bind(None);
            let searches = proxy.searches();
            proxy.pause_search(true);
            let start = Instant::now();
            http.probe(1, &login, 401)?;
            let search_elapsed = start.elapsed();
            ensure!(
                search_elapsed >= Duration::from_secs(2) && proxy.searches() == searches + 1,
                "search did not time out"
            );
            proxy.pause_search(false);
            proxy.pause_bind(Some("cold"));
            let root = Certificate::from_der(&cluster.automatic_http_root()?)?;
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            let address = format!("https://127.0.0.1:{}", http.ports[0]);
            let waiting = rt.block_on(async {
                let client = reqwest::Client::builder()
                    .no_proxy()
                    .tls_built_in_root_certs(false)
                    .add_root_certificate(root)
                    .build()?;
                let response = client
                    .get(format!("{address}/metrics"))
                    .basic_auth("cold0", Some(&password))
                    .send();
                tokio::pin!(response);
                while proxy.pending() == 0 {
                    ensure!(Instant::now() < end, "directory login did not reach provider");
                    tokio::select! {
                        _ = &mut response => anyhow::bail!("cold request completed before cancellation"),
                        _ = tokio::time::sleep(Duration::from_millis(10)) => {}
                    }
                }
                let started = Instant::now();
                let status = client.get(format!("{address}/v1/info")).send().await?;
                ensure!(status.status() == 200, "public probe delayed during login");
                // Running the blocking clients on a separate thread keeps their
                // runtime teardown outside the async request's executor.
                let held_cluster = &mut *cluster;
                let held_proxy = &proxy;
                std::thread::scope(|scope| {
                    scope.spawn(move || -> Result<()> {
                        roster(held_cluster)?;
                        let mut next = Some(original);
                        while let Some(uri) = next {
                            let page = actor.get(&uri)?;
                            page.assert_success()?;
                            next = page.next_uri()?;
                        }
                        // Ages must postdate the start of the blocked bind. A
                        // cached live roster alone cannot demonstrate renewal.
                        loop {
                            let since = started.elapsed().as_millis();
                            let rows = held_cluster.coordinator_worker_topology()?;
                            ensure!(held_proxy.pending() > 0, "pending login was not held");
                            if rows.len() == 3 && rows.iter().all(|row| row.is_eligible_live()
                                && u128::from(row.last_announce_age_ms) < since) {
                                break;
                            }
                            ensure!(Instant::now() < end, "workers failed to renew during login");
                            sleep(Duration::from_millis(100));
                        }
                        Ok(())
                    }).join().map_err(|_| anyhow::anyhow!("cursor reader panicked"))?
                })
            });
            drop(rt);
            waiting?;
            let cancelled = Instant::now();
            while proxy.pending() != 0 {
                ensure!(
                    Instant::now() < end && cancelled.elapsed() < Duration::from_secs(5),
                    "pending directory connections remained after cancellation"
                );
                sleep(Duration::from_millis(10));
            }
            proxy.pause_bind(None);
            http.probe(0, &login, 403)?;
            fs::write(
                d.root.join("directory.json"),
                serde_json::to_vec_pretty(&json!({
                    "bind_timeout_ms":bind_elapsed.as_millis(), "search_timeout_ms":search_elapsed.as_millis(),
                    "cold_binds":proxy.binds("cold0"), "pending_after_cancel":proxy.pending(),
                    "renewed_during_wait":3, "searches":proxy.searches()
                }))?,
            )?;
            roster(cluster)
        })
    })();
    proxy.close().and(db.close())?;
    result
}

fn bearer_config(d: &Deployment, key: &SigningKey) -> Result<ScenarioLaunchConfig> {
    let mut cfg = d.launch()?;
    let token_file = d.private.join("monitor.jwt");
    fs::write(&token_file, key.token("monitor", None)?)?;
    cfg.rpc_trust_fixture =
        RpcTrustFixture::automatic_encoded_ip().with_primary(PrimaryFixture::BearerHttps {
            token_file,
            dual: false,
        });
    for role in BOTH {
        cfg.config_overlay.set(
            role,
            RoleFile::Config,
            "http-server.authentication.type",
            "JWT",
        );
    }
    Ok(cfg)
}

fn tokens(http: &Endpoints, key: &SigningKey, expected: u16, expire: u64) -> Result<()> {
    for exp in [None, Some(expire)] {
        let auth = format!("Bearer {}", key.token("monitor", exp)?);
        for i in 0..4 {
            http.probe(i, &auth, expected)?;
        }
    }
    Ok(())
}

fn local_keys(
    cx: &ScenarioContext,
    d: &Deployment,
    old: &SigningKey,
    new: &SigningKey,
    expire: u64,
) -> Result<()> {
    let end = cx.deadline();
    for template in [false, true] {
        let name = if template { "template" } else { "static" };
        let mut cfg = bearer_config(d, old)?;
        let key = d.private.join("old.pem");
        let source = if template {
            d.private.join("${KID}.pem")
        } else {
            key.clone()
        };
        fs::write(&key, old.pem()?)?;
        fs::write(d.private.join("new.pem"), new.pem()?)?;
        for role in BOTH {
            cfg.config_overlay.set(
                role,
                RoleFile::Config,
                "http-server.authentication.jwt.key-file",
                source.display().to_string(),
            );
        }
        peer(cx, d, name, cfg, |cluster| {
            let http = Endpoints::new(cluster, end)?;
            tokens(&http, old, 200, expire)?;
            if template {
                fs::remove_file(&key)?;
            } else {
                fs::write(&key, new.pem()?)?;
            }
            tokens(&http, old, 200, expire)?;
            tokens(&http, new, if template { 200 } else { 401 }, expire)?;
            fs::write(d.private.join("monitor.jwt"), new.token("monitor", None)?)?;
            cluster.restart_fe_until(end)?;
            for i in 0..3 {
                cluster.restart_be_until(i, end)?;
            }
            d.record(cluster, &format!("{name}-restart"))?;
            let restarted = Endpoints::new(cluster, end)?;
            tokens(&restarted, new, 200, expire)?;
            tokens(&restarted, old, 401, expire)?;
            roster(cluster)
        })?;
    }
    Ok(())
}

fn failed_initial(cx: &ScenarioContext, d: &Deployment, issuer: &Issuer) -> Result<()> {
    use novarocks_test_support::{ManagedCommand, capture_command_until};
    let root = d.private.join("initial-failure");
    fs::create_dir(&root)?;
    fs::write(
        root.join("node.properties"),
        format!(
            "node.environment=auth_test\nnode.id=initial\nnode.internal-address=127.0.0.1\nnode.bind-ip=127.0.0.1\nnode.data-dir={}/data\n",
            root.display()
        ),
    )?;
    fs::write(root.join("novarocks.properties"), "")?;
    fs::write(
        root.join("config.properties"),
        format!(
            "coordinator=true\ninternal-communication.shared-secret={}\nhttp-server.http.port=0\nhttp-server.process-forwarded=ACCEPT\nhttp-server.authentication.type=JWT\nhttp-server.authentication.jwt.key-file={}\n",
            uuid::Uuid::now_v7().simple(),
            issuer.url("initial")
        ),
    )?;
    issuer.reply(503, "unavailable");
    let mut cmd = ManagedCommand::new(cx.primary_binary());
    cmd.args(["run", "--etc-dir"])
        .arg(&root)
        .env("SSL_CERT_FILE", d.private.join("sources/ca.pem"))
        .observe_group_exit_until(cx.deadline());
    let run = capture_command_until(
        cmd,
        tempfile::tempfile()?,
        tempfile::tempfile()?,
        cx.deadline(),
    )?;
    let rejected = run.group_exit_observed()
        && !run.timed_out
        && run.failures.is_empty()
        && !run.output.status.success()
        && String::from_utf8_lossy(&run.output.stderr).contains("JWKS");
    run.release_diagnostics()?;
    ensure!(
        rejected && issuer.requests("initial") > 0,
        "first JWKS failure did not prevent startup"
    );
    Ok(())
}

fn remote_keys(
    cx: &ScenarioContext,
    d: &Deployment,
    tls: &TlsFixture,
    long: bool,
    expire: u64,
) -> Result<()> {
    let old = SigningKey::new("old", Algorithm::Es256)?;
    let new = SigningKey::new("new", Algorithm::Es512)?;
    let end = cx.deadline();
    local_keys(cx, d, &old, &new, expire)?;
    let mut issuer = Issuer::start(Some(tls), &[&old])?;
    let result = (|| {
        failed_initial(cx, d, &issuer)?;
        issuer.publish(&[&old]);
        let mut cfg = bearer_config(d, &old)?;
        for env in [&mut cfg.child_environment.fe, &mut cfg.child_environment.be] {
            env.insert(
                "SSL_CERT_FILE".into(),
                d.private.join("sources/ca.pem").display().to_string(),
            );
        }
        for (role, name) in ROLES.into_iter().zip(NAMES) {
            cfg.config_overlay.set(
                role,
                RoleFile::Config,
                "http-server.authentication.jwt.key-file",
                issuer.url(name),
            );
        }
        peer(cx, d, "jwks", cfg, |cluster| {
            let http = Endpoints::new(cluster, end)?;
            let started = Instant::now();
            let mut observations = vec![];
            for attempt in 1..=if long { 3 } else { 1 } {
                if attempt == 2 {
                    issuer.reply(503, "unavailable");
                } else if attempt == 3 {
                    issuer.publish(&[&new]);
                }
                // Wait for each real request. The production refresh cadence is
                // unchanged. A request alone is not evidence of key publication.
                while NAMES.iter().any(|name| issuer.requests(name) < attempt) {
                    cx.remaining("wait for the scheduled JWKS retrieval")?;
                    sleep(Duration::from_secs(1));
                }
                if attempt == 3 {
                    let next = format!("Bearer {}", new.token("monitor", None)?);
                    for i in 0..4 {
                        loop {
                            let response = http
                                .client
                                .get(format!("https://127.0.0.1:{}/metrics", http.ports[i]))
                                .header("Authorization", &next)
                                .send()?;
                            if response.status() == 200 {
                                break;
                            }
                            ensure!(response.status() == 401, "unexpected new-token response");
                            cx.remaining("wait for a published key set")?;
                            sleep(Duration::from_millis(50));
                        }
                    }
                    fs::write(d.private.join("monitor.jwt"), new.token("monitor", None)?)?;
                }
                let active = if attempt == 3 { &new } else { &old };
                let denied = if attempt == 3 { &old } else { &new };
                tokens(&http, active, 200, expire)?;
                tokens(&http, denied, 401, expire)?;
                let auth = format!("Bearer {}", active.token("alice", None)?);
                http.query(d, &format!("jwks-{attempt}"), &auth, end)?;
                roster(cluster)?;
                let counts = NAMES.map(|name| issuer.requests(name));
                ensure!(
                    counts == [attempt; 4],
                    "unexpected role refresh request counts"
                );
                observations.push(json!({"attempt":attempt,"roles":NAMES,"requests":counts,"elapsed_ms":started.elapsed().as_millis(),
                    "response":if attempt==2{503}else{200},"accepted":if attempt==3{"new"}else{"old"},"with_and_without_exp":true}));
                fs::write(
                    d.root.join("jwks.json"),
                    serde_json::to_vec_pretty(&observations)?,
                )?;
            }
            Ok(())
        })
    })();
    issuer.close()?;
    result
}

pub(super) fn run(cx: &mut ScenarioContext, d: &Deployment) -> Result<()> {
    let settings: Value = serde_json::from_slice(&fs::read(d.private.join("remote-auth.json"))?)?;
    let image = settings["ldap"]
        .as_str()
        .context("missing bound LDAP input")?;
    let long = settings["sequence"] == "loss-and-removal";
    listeners(cx, d)?;
    let sources = d.private.join("sources");
    fs::create_dir(&sources)?;
    let tls = TlsFixture::new(&sources)?;
    directory(cx, d, &tls, image)?;
    cx.action("Verified LDAPS bind, service search, independent groups, cache, rejection, timeout and cancellation");
    let expire = (SystemTime::now() + cx.remaining("set JWT lifetime")?)
        .duration_since(UNIX_EPOCH)?
        .as_secs()
        + 1;
    remote_keys(cx, d, &tls, long, expire)?;
    cx.action(if long {"Verified static and templated JWT keys plus scheduled JWKS loss and key removal on all roles"}
        else {"Verified local JWT restarts and initial JWKS only, scheduled loss and removal NOT_RUN"});
    Ok(())
}
