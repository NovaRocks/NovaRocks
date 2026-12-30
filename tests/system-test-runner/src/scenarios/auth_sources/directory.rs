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
    let filter = format!(
        "ldap.user-base-dn={BASE}\nldap.group-auth-pattern=(&(uid=${{USER}})(description=member))"
    );
    let direct = format!(
        "ldap.user-bind-pattern=uid=missing-${{USER}},{BASE}:uid=${{USER}},{BASE}\n{filter}"
    );
    let service =
        format!("ldap.bind-dn=uid=service,{BASE}\nldap.bind-password={PASSWORD}\n{filter}");
    for (role, name, mode, ttl, ignore) in [
        (RoleTarget::Fe, "qualified", &direct, "6s", false),
        (RoleTarget::Be(0), "service", &service, "0s", false),
        (RoleTarget::Be(1), "ignore", &service, "0s", true),
        (RoleTarget::Be(2), "direct", &direct, "0s", false),
    ] {
        s.plugin(name,0,&format!("{mode}\nldap.ignore-referrals={ignore}\nldap.timeout.connect=2s\nldap.timeout.read=1s\nldap.cache-ttl={ttl}"))?;
        set(launch, role, "http-server.authentication.type", "PASSWORD");
        if name == "service" {
            s.passwords(launch, role, &[name, "file"]);
        } else {
            s.passwords(launch, role, &[name]);
        }
    }
    Ok(())
}

pub(super) fn run(cx: &mut ScenarioContext, s: &State) -> Result<()> {
    let end = cx.deadline();
    let http = Primary::new(cx.handle(), end)?;
    let db = s.directory.as_ref().unwrap();
    let a = &s.proxies[0];
    let b = &s.proxies[1];
    let login = basic("alice");
    let client = actor(cx, s.dir(), &login, "alice", "ldap-owner")?;
    let wrong = format!("Basic {}", STANDARD.encode("alice:incorrect"));
    jdbc(cx, s.dir(), "alice", "password", "alice", "success", end)?;
    identity(&client)?;
    for index in 0..4 {
        http.check(index, &login, 200, &[])?;
        http.check(index, &wrong, 401, &[BASIC])?;
    }
    let before = a.binds("alice");
    http.check(3, &login, 200, &[])?;
    http.check(3, &login, 200, &[])?;
    ensure!(a.binds("alice") == before + 2);
    cx.action("Validated JDBC, group-file identity, LDAPS client certificate and cold direct and service logins on all roles");

    // Use a fresh positive interval, independent of the time spent starting JDBC.
    std::thread::sleep(Duration::from_secs(7));
    let original = Original::submit(&client)?;
    db.set_member("alice", false, end)?;
    let current = a.binds("alice");
    http.check(0, &login, 200, &[])?;
    ensure!(a.binds("alice") == current);
    http.check(3, &login, 401, &[BASIC])?;
    std::thread::sleep(Duration::from_secs(7));
    original.revoked(&client, BASIC)?;
    ensure!(a.binds("alice") > current + 1);
    db.set_member("alice", true, end)?;
    controls(&client, &client)?;
    cx.action("Observed LDAP cache expiry after group withdrawal, separate statement credentials, continuation rights and current management actions");

    let attempts = a.binds("service");
    a.reject_bind(Some("service"));
    http.check(1, &login, 200, &[])?;
    http.check(2, &login, 401, &[BASIC])?;
    ensure!(a.binds("service") == attempts + 2);
    a.reject_bind(None);
    http.check(0, &login, 200, &[])?;
    a.offline(true);
    http.check(0, &login, 200, &[])?;
    http.check(0, &basic("cold0"), 401, &[BASIC])?;
    http.check(1, &login, 401, &[BASIC])?;
    a.offline(false);
    for (which, index) in [("service", 1), ("alice", 1), ("alice", 3)] {
        let n = a.binds(which);
        a.pause_bind(Some(which));
        let start = Instant::now();
        http.check(index, &login, 401, &[BASIC])?;
        a.pause_bind(None);
        ensure!(a.binds(which) == n + 1 && start.elapsed() >= Duration::from_secs(2));
    }
    for index in [1, 3] {
        let n = a.searches();
        a.pause_search(true);
        let start = Instant::now();
        http.check(index, &login, 401, &[BASIC])?;
        a.pause_search(false);
        ensure!(a.searches() == n + 1 && start.elapsed() >= Duration::from_secs(1));
    }
    cx.action("Service invalidCredentials continued to file, transport and both timeout phases stopped at Basic 401");

    a.referral(Some(&b.url()));
    let hits = b.searches();
    let user_binds = a.binds("alice");
    http.check(1, &login, 200, &[])?;
    ensure!(b.searches() == hits + 1 && a.binds("alice") == user_binds + 1);
    b.different_dn(true);
    http.check(1, &login, 200, &[])?;
    ensure!(
        b.searches() == hits + 2 && a.binds("alice") == user_binds + 1,
        "ambiguous DN must advance to file before any user bind"
    );
    b.different_dn(false);
    b.offline(true);
    http.check(1, &login, 401, &[BASIC])?;
    b.offline(false);
    let ignored = b.searches();
    http.check(2, &login, 200, &[])?;
    ensure!(b.searches() == ignored);
    a.referral(None);
    http.check(1, &login, 200, &[])?;
    cx.action("Same, distinct, unreachable and explicitly ignored referred directories had distinct bind and search traces");

    let mut plain = s.base(false, false);
    s.plugin(
        "plain",
        2,
        &format!("ldap.user-bind-pattern=uid=${{USER}},{BASE}"),
    )?;
    // The first address refuses connections, and the second one names the parent
    // of the configured search base.
    let closed = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    let (child, parent) = BASE.split_once(',').context("nested directory base")?;
    fs::write(
        s.dir().join("rooted"),
        format!(
            "password-authenticator.name=ldap\nldap.url=ldaps://{closed} {}/{parent}\nldap.ssl-trust-certificate={}\nldap.bind-dn=uid=service,{BASE}\nldap.bind-password={PASSWORD}\nldap.user-base-dn={child}\nldap.group-auth-pattern=(&((uid=${{USER}})) (description=member) )\nldap.cache-ttl=0s\n",
            b.url(),
            s.path("ca.pem"),
        ),
    )?;
    let unrelated = tempfile::tempdir()?;
    let _other = TlsFixture::new(unrelated.path())?;
    fs::write(
        s.dir().join("untrusted"),
        format!(
            "password-authenticator.name=ldap\nldap.url={}\nldap.user-bind-pattern=uid=${{USER}},{BASE}\nldap.ssl.truststore.path={}\n",
            b.url(),
            unrelated.path().join("ca.pem").display()
        ),
    )?;
    for role in ROLES {
        set(
            &mut plain,
            role,
            "http-server.authentication.type",
            "PASSWORD",
        );
        s.passwords(
            &mut plain,
            role,
            match role {
                RoleTarget::Be(1) => &["rooted"],
                RoleTarget::Be(2) => &["file", "untrusted"],
                _ => &["plain"],
            },
        );
    }
    peer(cx, "plaintext-and-untrusted", plain, |cluster| {
        let other = Primary::new(cluster, end)?;
        other.check(0, &login, 200, &[])?;
        other.check(1, &login, 200, &[])?;
        // The normal file user lets the launch probes complete. Only LDAP
        // can authenticate this second user, with the same directory data.
        let only_directory = basic("cold0");
        let count = s.proxies[2].binds("cold0");
        other.check(1, &only_directory, 200, &[])?;
        ensure!(s.proxies[2].binds("cold0") == count + 1);
        let searches = b.searches();
        other.check(2, &only_directory, 200, &[])?;
        ensure!(b.searches() == searches + 1);
        other.check(3, &only_directory, 401, &[BASIC])
    })?;
    cx.action("Explicit plaintext LDAP succeeded, unrelated LDAPS CA failed, a second address with a search root answered");
    Ok(())
}
