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

use super::*;
use novarocks_observation_markers::ROLE_JWKS_REFRESHED;
use std::{
    collections::VecDeque,
    time::{SystemTime, UNIX_EPOCH},
};

pub(super) const ROUNDS: usize = 7;

#[derive(Default)]
pub(super) struct Rounds {
    gates: VecDeque<Vec<RoleRendezvous>>,
    done: usize,
    success: [Option<u128>; 4],
}

impl Rounds {
    pub fn plan(&mut self, end: Instant, count: usize) -> Result<ClusterTestSessionPlan> {
        let mut plan = ClusterTestSessionPlan::new(end)?;
        self.gates.resize_with(count, Vec::new);
        for role in [
            RoleSlot::Coordinator,
            RoleSlot::Backend(0),
            RoleSlot::Backend(1),
            RoleSlot::Backend(2),
        ] {
            let launch = plan.reserve_launch(role)?;
            let mut grants = vec![];
            for (round, roles) in self.gates.iter_mut().enumerate() {
                let token = plan.fresh_domain_secret()?;
                roles.push(RoleRendezvous::bind(&token)?);
                grants.push(DomainGrant {
                    domain: ROLE_LIFECYCLE_DOMAIN.into(),
                    grant_id: format!("refresh-{round}"),
                    parameters: json!({"point":ROLE_REFRESH_JWKS,"token":token}),
                });
            }
            plan.authorize_launch(&launch, grants, vec![])?;
        }
        Ok(plan)
    }

    pub fn trigger(&mut self, issuer: &Issuer, end: Instant) -> Result<()> {
        self.done += 1;
        for (gate, role) in self
            .gates
            .pop_front()
            .context("missing JWKS authorization")?
            .into_iter()
            .zip(NAMES)
        {
            let socket = gate.accept(end)?;
            ensure!(
                issuer.requests(role) == self.done,
                "unexpected pre-trigger fetches on {role}"
            );
            drop(socket);
        }
        while NAMES
            .iter()
            .any(|name| issuer.requests(name) < self.done + 1)
        {
            ensure!(Instant::now() < end, "refresh did not reach issuer");
            std::thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    }

    pub fn refresh(
        &mut self,
        cluster: &CrossProcessCluster,
        issuer: &Issuer,
        publish: bool,
        end: Instant,
    ) -> Result<()> {
        self.trigger(issuer, end)?;
        let attempt = self.done + 1;
        let (fe, bes) = cluster.process_launch_identities();
        for (i, role) in std::iter::once(fe).chain(bes).enumerate() {
            let prefix = format!(
                "{ROLE_JWKS_REFRESHED} pid={} attempt={attempt} published=",
                role.pid
            );
            loop {
                let log = if i == 0 {
                    cluster.fe_log_contents()?
                } else {
                    cluster.be_log_contents(i - 1)?
                };
                if let Some(line) = log
                    .lines()
                    .find_map(|l| l.split_once(&prefix).map(|(_, suffix)| suffix))
                {
                    let (published, success) = line
                        .split_once(" last_success=")
                        .context("missing key publication clock")?;
                    ensure!(published.parse::<bool>()? == publish);
                    let stamp = success.trim().parse::<u128>()?;
                    if let Some(last) = self.success[i] {
                        ensure!(if publish { stamp > last } else { stamp == last });
                    }
                    self.success[i] = Some(stamp);
                    ensure!(issuer.requests(NAMES[i]) == attempt);
                    break;
                }
                ensure!(Instant::now() < end, "missing {prefix}");
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        Ok(())
    }
}

fn rotation(
    cluster: &CrossProcessCluster,
    rounds: &mut Rounds,
    issuer: &Issuer,
    keys: (&SigningKey, &SigningKey),
    dir: &Path,
    end: Instant,
    query: Option<&TrinoClient>,
) -> Result<()> {
    let (old, new) = keys;
    let http = Primary::new(cluster, end)?;
    for name in NAMES {
        ensure!(
            issuer.requests(name) == 1,
            "expected exactly one startup fetch on {name}"
        );
    }
    let first = bearer(old)?;
    let next = bearer(new)?;
    let check = |credential: &str, ok: bool| -> Result<()> {
        for i in 0..4 {
            http.check(
                i,
                credential,
                if ok { 200 } else { 401 },
                if ok { &[] } else { &[BEARER] },
            )?;
            http.live(i)?;
        }
        Ok(())
    };
    check(&first, true)?;
    check(&next, false)?;
    let exp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() + 5;
    let short = format!("Bearer {}", old.token("alice@corp", Some(exp))?);
    let short_query = query
        .map(|cx| -> Result<_> {
            let actor = cx.with_session(&[("authorization", &short)]);
            let pending = Original::submit(&actor)?;
            Ok((actor, pending))
        })
        .transpose()?;
    issuer.reply(503, "unavailable");
    rounds.refresh(cluster, issuer, false, end)?;
    http.check(0, &short, 200, &[])?;
    issuer.reply(200, "{");
    rounds.refresh(cluster, issuer, false, end)?;
    check(&first, true)?;
    std::thread::sleep(
        (UNIX_EPOCH + Duration::from_secs(exp + 1))
            .duration_since(SystemTime::now())
            .unwrap_or_default(),
    );
    http.check(0, &short, 401, &[BEARER])?;
    http.check(0, &first, 200, &[])?;
    if let Some((actor, pending)) = short_query {
        pending.revoked(&actor, BEARER)?;
    }
    issuer.publish(&[new]);
    rounds.refresh(cluster, issuer, true, end)?;
    check(&first, false)?;
    check(&next, true)?;
    http.check(0, &short, 401, &[BEARER])?;
    issuer.reply(200,r#"{"keys":[{"kty":"OKP","crv":"Ed25519","kid":"new","x":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"}]}"#);
    rounds.refresh(cluster, issuer, true, end)?;
    check(&next, false)?;
    issuer.publish(&[old, new]);
    rounds.refresh(cluster, issuer, true, end)?;
    check(&first, true)?;
    check(&next, true)?;
    issuer.publish(&[]);
    rounds.refresh(cluster, issuer, true, end)?;
    check(&first, false)?;
    check(&next, false)?;
    issuer.publish(&[new]);
    rounds.refresh(cluster, issuer, true, end)?;
    fs::write(dir.join("token"), new.token("alice@corp", None)?)?;
    check(&next, true)?;
    check(&first, false)?;
    cluster.launched_worker_topology()?;
    Ok(())
}

fn local(cx: &ScenarioContext, s: &State, template: bool) -> Result<()> {
    let mut launch = s.base(true, false);
    let file = if template { "${KID}.pem" } else { "old.pem" };
    for role in [RoleTarget::Fe, RoleTarget::AllBe] {
        set(&mut launch, role, "http-server.authentication.type", "JWT");
        set(
            &mut launch,
            role,
            "http-server.authentication.jwt.key-file",
            s.path(file),
        );
    }
    let end = cx.deadline();
    let key = s.dir().join("old.pem");
    let token = s.dir().join("token");
    fs::write(&key, s.old.pem()?)?;
    fs::write(s.dir().join("new.pem"), s.new.pem()?)?;
    fs::write(&token, s.old.token("alice@corp", None)?)?;
    peer(
        cx,
        if template { "template" } else { "static" },
        launch,
        |cluster| {
            let old = bearer(&s.old)?;
            let new = bearer(&s.new)?;
            let client = Primary::new(cluster, end)?;
            for i in 0..4 {
                client.check(i, &old, 200, &[])?;
            }
            if template {
                fs::remove_file(&key)?;
            } else {
                fs::write(&key, s.new.pem()?)?;
            }
            for i in 0..4 {
                client.check(i, &old, 200, &[])?;
                if template {
                    client.check(i, &new, 200, &[])?;
                } else {
                    client.check(i, &new, 401, &[BEARER])?;
                }
            }
            fs::write(&token, s.new.token("alice@corp", None)?)?;
            cluster.restart_fe_until(end)?;
            for i in 0..3 {
                cluster.restart_be_until(i, end)?;
            }
            let restarted = Primary::new(cluster, end)?;
            for i in 0..4 {
                restarted.check(i, &new, 200, &[])?;
                restarted.check(i, &old, 401, &[BEARER])?;
            }
            Ok(())
        },
    )
}

pub(super) fn run(cx: &mut ScenarioContext, s: &mut State) -> Result<()> {
    let end = cx.deadline();
    let dir = s.files.path();
    untrusted_issuer(cx, s.issuer.as_ref().unwrap())?;
    idle(cx.trino_port(), dir)?;
    let old = bearer(&s.old)?;
    let original = actor(cx, dir, &old, "alice", "jwt-old")?;
    jdbc(cx, dir, "alice", "token", "alice", "success", end)?;
    jdbc(cx, dir, "alice@corp", "token", "alice", "statement", end)?;
    let http = Primary::new(cx.handle(), end)?;
    let head = || {
        http.client
            .head(http.url(0, "/v1/statement"))
            .header("authorization", &old)
    };
    verify(head().send()?, 200, &[])?;
    verify(
        head().header("x-trino-user", "alice@corp").send()?,
        403,
        &[],
    )?;
    let denied = actor(cx, dir, &old, "alice@corp", "jwt-unmapped")?.submit("SELECT 1")?;
    let error = super::super::trino_protocol::require_error(
        &denied,
        (4, "PERMISSION_DENIED", "USER_ERROR"),
    )?;
    ensure!(error["stats"]["state"] == "FAILED");
    identity(&original)?;
    super::super::auth_g1::protocol::settings(&original, false)?;
    cx.action("Verified JWT-only connection validation, unmapped echo rejection, JDBC pagination and G1 session settings");
    let pending = Original::submit(&original)?;
    let issuer = s.issuer.as_ref().unwrap();
    rotation(
        cx.handle(),
        &mut s.gates,
        issuer,
        (&s.old, &s.new),
        dir,
        end,
        Some(&original),
    )?;
    pending.revoked(&original, BEARER)?;
    let current = actor(cx, dir, &bearer(&s.new)?, "alice", "jwt-new")?;
    controls(&current, &current)?;
    cx.action("Verified HTTPS JWKS retained publication on consecutive failures, exp, ES512, OKP, empty, recovery and revoked query controls on FE and all workers");
    fs::write(dir.join("token"), s.old.token("alice@corp", None)?)?;
    let mut plain = Issuer::start(None, &[&s.old])?;
    let mut launch = s.base(true, false);
    s.remote(&mut launch, &plain, "JWT");
    let mut gates = Rounds::default();
    let plan = gates.plan(end, ROUNDS)?;
    let mut cluster = cx.launch_peer_cluster_with_test_session("http-keys", launch, plan)?;
    let result = rotation(
        &cluster,
        &mut gates,
        &plain,
        (&s.old, &s.new),
        dir,
        end,
        None,
    );
    cluster.shutdown()?;
    plain.close()?;
    result?;
    cx.action("Repeated the publication sequence with explicit HTTP JWKS");
    local(cx, s, false)?;
    local(cx, s, true)?;
    cx.action(
        "Verified changed static key and removed template kid persist only until role restart",
    );
    Ok(())
}

fn untrusted_issuer(cx: &ScenarioContext, issuer: &Issuer) -> Result<()> {
    use novarocks_test_support::{ManagedCommand, capture_command_until};
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let _unrelated = TlsFixture::new(root)?;
    fs::write(
        root.join("node.properties"),
        format!(
            "node.environment=auth_test\nnode.id=untrusted\nnode.internal-address=127.0.0.1\nnode.bind-ip=127.0.0.1\nnode.data-dir={}/data\n",
            root.display()
        ),
    )?;
    fs::write(
        root.join("config.properties"),
        format!(
            "coordinator=true\ninternal-communication.shared-secret=0123456789abcdef0123456789abcdef\nhttp-server.http.port=0\nhttp-server.process-forwarded=ACCEPT\nhttp-server.authentication.type=JWT\nhttp-server.authentication.jwt.key-file={}\n",
            issuer.url("untrusted")
        ),
    )?;
    fs::write(root.join("novarocks.properties"), "")?;
    let mut command = ManagedCommand::new(cx.primary_binary());
    command
        .args(["run", "--etc-dir"])
        .arg(root)
        .env("SSL_CERT_FILE", root.join("ca.pem"))
        .observe_group_exit_until(cx.deadline());
    let result = capture_command_until(
        command,
        tempfile::tempfile()?,
        tempfile::tempfile()?,
        cx.deadline(),
    )?;
    let output = String::from_utf8_lossy(&result.output.stderr);
    ensure!(
        result.group_exit_observed()
            && result.failures.is_empty()
            && !result.timed_out
            && !result.output.status.success()
    );
    ensure!(
        output.contains("TLS failure")
            && output.contains("JWKS")
            && issuer.requests("untrusted") == 0,
        "expected an untrusted issuer before role readiness"
    );
    result.release_diagnostics()?;
    Ok(())
}

fn idle(port: u16, dir: &Path) -> Result<()> {
    use rustls::{
        ClientConfig, ClientConnection, RootCertStore, StreamOwned,
        pki_types::{CertificateDer, pem::PemObject},
    };
    use std::{
        io::{Read, Write},
        sync::Arc,
    };
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from_pem_file(dir.join("ca.pem"))?)?;
    let config =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();
    let conn = ClientConnection::new(Arc::new(config), "auth.test".try_into()?)?;
    let stream = std::net::TcpStream::connect(("127.0.0.1", port))?;
    stream.set_read_timeout(Some(Duration::from_secs(10)))?;
    let mut tls = StreamOwned::new(conn, stream);
    tls.write_all(b"HEAD /v1/statement HTTP/1.1\r\nHost: auth.test\r\n")?;
    tls.flush()?;
    let start = Instant::now();
    let result = tls.read(&mut [0]);
    ensure!(
        matches!(result, Ok(0))
            || result.is_err_and(|e| matches!(
                e.kind(),
                std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
            ))
    );
    ensure!(start.elapsed() >= Duration::from_millis(1900));
    Ok(())
}
