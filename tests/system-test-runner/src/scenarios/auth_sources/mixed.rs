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

pub(super) fn configure(s: &State, launch: &mut ScenarioLaunchConfig) -> Result<()> {
    s.plugin(
        "directory",
        0,
        &format!("ldap.user-bind-pattern=uid=${{USER}},{BASE}\nldap.cache-ttl=0s"),
    )?;
    s.remote(launch, s.issuer.as_ref().unwrap(), "PASSWORD,JWT");
    for role in ROLES {
        if role == RoleTarget::Fe || role == RoleTarget::Be(1) {
            s.passwords(launch, role, &["file", "directory"]);
        } else {
            s.passwords(launch, role, &["directory", "file"]);
            set(
                launch,
                role,
                "http-server.authentication.type",
                "JWT,PASSWORD",
            );
        }
        set(
            launch,
            role,
            "http-server.authentication.password.user-mapping.pattern",
            "([^@]+)(?:@corp)?",
        );
    }
    Ok(())
}

fn load(cx: &mut ScenarioContext, http: &Primary, token: &str, actor: &TrinoClient) -> Result<()> {
    for worker in cx.process_launch_identities().1 {
        let dir = &worker
            .ready
            .as_ref()
            .context("missing BE readiness")?
            .etc_dir;
        let config = fs::read_to_string(dir.join("config.properties"))?;
        ensure!(config.lines().any(|l| l.replace("\\:", ":")
            == format!("discovery.uri=https://127.0.0.1:{}", http.ports[0])));
    }
    let baseline = cx.handle().launched_worker_topology()?;
    let mut renewed = [false; 3];
    let mut last = baseline
        .iter()
        .map(|r| r.last_announce_age_ms)
        .collect::<Vec<_>>();
    let until = Instant::now() + Duration::from_secs(31);
    std::thread::scope(|scope| -> Result<()> {
        let mut jobs = vec![];
        for index in [0, 0, 0, 1] {
            jobs.push(scope.spawn(move || -> Result<usize> {
                let mut count = 0;
                while Instant::now() < until {
                    verify(
                        http.client
                            .head(http.url(
                                index,
                                if index == 0 {
                                    "/v1/statement"
                                } else {
                                    "/metrics"
                                },
                            ))
                            .header("authorization", token)
                            .send()?,
                        200,
                        &[],
                    )?;
                    count += 1;
                }
                Ok(count)
            }));
        }
        while Instant::now() < until {
            http.live(0)?;
            http.live(1)?;
            identity(actor)?;
            let rows = cx.handle().launched_worker_topology()?;
            ensure!(rows.len() == 3);
            for (i, row) in rows.iter().enumerate() {
                ensure!(
                    row.is_eligible_live()
                        && row.last_announcer_process_id == baseline[i].last_announcer_process_id
                );
                renewed[i] |= row.last_announce_age_ms < last[i];
                last[i] = row.last_announce_age_ms;
            }
            cx.action(format!("ES256 concurrent HEAD 3 FE + 1 BE, public probes and data pages on {:?}, eligible announcers {:?}, ages {last:?}",http.ports,rows.iter().map(|r|&r.last_announcer_process_id).collect::<Vec<_>>()));
            std::thread::sleep(Duration::from_millis(750));
        }
        for job in jobs {
            ensure!(
                job.join()
                    .map_err(|_| anyhow::anyhow!("JWT actor panicked"))??
                    > 0
            );
        }
        ensure!(
            renewed.into_iter().all(|seen| seen),
            "missing renewal under JWT load"
        );
        Ok(())
    })
}

pub(super) fn run(cx: &mut ScenarioContext, s: &mut State) -> Result<()> {
    let end = cx.deadline();
    let http = Primary::new(cx.handle(), end)?;
    let token = bearer(&s.old)?;
    let a = &s.proxies[0];
    for (role, order) in [(0, [BASIC, BEARER]), (1, [BEARER, BASIC])] {
        http.check(role, "", 401, &order)?;
        http.check(role, "Bearer invalid", 401, &order)?;
        http.check(role, &basic("missing"), 401, &order)?;
        let hits = a.binds("alice");
        http.check(role, &basic("alice"), 200, &[])?;
        ensure!(a.binds("alice") == hits + role);
        http.check(role, &token, 200, &[])?;
    }
    let clear = format!(
        "http://127.0.0.1:{}/v1/statement",
        http.plain.context("missing HTTP")?
    );
    verify(
        http.client
            .head(clear)
            .header("authorization", &token)
            .send()?,
        403,
        &[],
    )?;
    let login = basic("alice@corp");
    let mapped = actor(cx, s.dir(), &login, "alice@corp", "password-login")?;
    identity(&mapped)?;
    let echo = [("x-trino-original-user", "alice@corp")];
    identity(&actor(cx, s.dir(), &login, "alice", "password-mapped")?.with_session(&echo))?;
    let denied = mapped.with_session(&echo).submit("SELECT 1")?;
    let error = super::super::trino_protocol::require_error(
        &denied,
        (4, "PERMISSION_DENIED", "USER_ERROR"),
    )?;
    ensure!(error["stats"]["state"] == "FAILED");
    let owner = actor(cx, s.dir(), &token, "alice", "jwt-group")?;
    let manager = actor(cx, s.dir(), &basic("bob"), "bob", "file-manager")?;
    identity(&owner)?;
    controls(&owner, &manager)?;
    cx.action("Verified both plugin and challenge orders, PASSWORD echo selection, default HTTP denial and cross-user query controls");
    load(cx, &http, &token, &owner)?;

    let mut launch = s.base(true, true);
    for role in ROLES {
        set(
            &mut launch,
            role,
            "http-server.authentication.allow-insecure-over-http",
            "true",
        );
        set(
            &mut launch,
            role,
            "http-server.authentication.type",
            if role == RoleTarget::Fe {
                "INSECURE,JWT,PASSWORD"
            } else {
                "JWT,INSECURE,PASSWORD"
            },
        );
        set(
            &mut launch,
            role,
            "http-server.authentication.jwt.key-file",
            s.path("old.pem"),
        );
        s.passwords(&mut launch, role, &["directory"]);
    }
    peer(cx, "insecure-order", launch, |cluster| {
        let p = Primary::new(cluster, end)?;
        let start = a.binds("alice");
        let path = format!(
            "http://127.0.0.1:{}/v1/statement",
            p.plain.context("missing secondary listener")?
        );
        for auth in [basic("alice"), token.clone()] {
            verify(
                p.client.head(&path).header("authorization", auth).send()?,
                401,
                &[BASIC],
            )?;
        }
        let reported = |uri: &str| {
            p.client
                .get(uri)
                .header("authorization", &token)
                .header("x-trino-user", "bob")
        };
        verify(
            reported(&path.replace("/v1/statement", "/metrics")).send()?,
            200,
            &[],
        )?;
        verify(reported(&p.url(0, "/metrics")).send()?, 200, &[])?;
        verify(reported(&p.url(1, "/metrics")).send()?, 403, &[])?;
        ensure!(a.binds("alice") == start);
        Ok(())
    })?;
    cx.action("Verified explicit HTTP self-report and opposite HTTPS method precedence");
    let issuer = s.issuer.as_ref().unwrap();
    s.gates.refresh(cx.handle(), issuer, true, end)?;
    issuer.pause(true);
    s.gates.trigger(issuer, end)?;
    http.check(0, &token, 200, &[])?;
    cx.action("Held the only refresh on each dual-listener role for actual teardown");
    Ok(())
}
