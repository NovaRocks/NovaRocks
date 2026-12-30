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

//! Trino 484 reads the same directory with the same group settings, one deployment
//! at a time. It supplies every expected group set.
//!
//! Its own connection has no certificate files. JNDI loads the socket factory of
//! the Trino 484 group provider through the server's class loader, where the
//! configured SSL context is never set, so `ldap.ssl.*` always yields no groups.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

/// `alice` is an alias, `erin` has no group and `ghost` has no entry.
const USERS: [&str; 4] = ["alice", "carol", "erin", "ghost"];

/// Proxies of the roles, which require a client certificate, and of the reference.
const SECURE: usize = 0;
const PLAIN: usize = 2;

type Settings = &'static [(&'static str, &'static str)];
pub(super) const MEMBER_OF: Settings = &[];
const SEARCH: Settings = &[
    ("ldap.use-group-filter", "true"),
    ("ldap.group-base-dn", "ou=groups,dc=auth,dc=test"),
    ("ldap.group-search-filter", "(cn=trino_*)"),
    ("group-provider.group-case", "UPPER"),
];
const WRONG_FILTER: Settings = &[("ldap.user-search-filter", "((uid={0}))")];

/// Directory lookups through one proxy, before the certificate settings.
pub(super) fn provider(s: &State, proxy: usize, settings: Settings) -> Vec<(&'static str, String)> {
    [
        ("group-provider.name", "ldap".to_owned()),
        ("ldap.url", s.proxies[proxy].url()),
        ("ldap.admin-user", format!("uid=lookup,{BASE}")),
        ("ldap.admin-password", "${ENV:AUTH_LOOKUP_PASSWORD}".into()),
        ("ldap.user-base-dn", PEOPLE.into()),
    ]
    .into_iter()
    .chain(settings.iter().map(|&(key, value)| (key, value.into())))
    .collect()
}

pub(super) fn pem_stores(s: &State) -> [(&'static str, String); 2] {
    [
        ("ldap.ssl.truststore.path", s.path("ca.pem")),
        ("ldap.ssl.keystore.path", s.path("client.pem")),
    ]
}

/// Passwords come from a file, so only group lookups reach the directory.
pub(super) fn deployment(s: &State, groups: &[(&str, String)]) -> ScenarioLaunchConfig {
    let mut launch = s.with_groups(false, false, groups);
    for role in ROLES {
        set(
            &mut launch,
            role,
            "http-server.authentication.type",
            "PASSWORD",
        );
        s.passwords(&mut launch, role, &["file"]);
    }
    for environment in [
        &mut launch.child_environment.fe,
        &mut launch.child_environment.be,
    ] {
        environment.insert("AUTH_LOOKUP_PASSWORD".into(), LOOKUP_PASSWORD.into());
    }
    launch
}

pub(super) fn launch(s: &State, settings: Settings) -> Result<ScenarioLaunchConfig> {
    let mut groups = provider(s, SECURE, settings);
    groups.extend(pem_stores(s));
    Ok(deployment(s, &groups))
}

/// Containers read and write these files, so they live apart from the other
/// private inputs.
struct Shared(std::path::PathBuf);

impl Shared {
    fn new(cx: &ScenarioContext, s: &State, image: &str, deadline: Instant) -> Result<Self> {
        use std::os::unix::fs::PermissionsExt;
        let dir = s.dir().canonicalize()?.join("reference");
        fs::create_dir(&dir)?;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755))?;
        for name in ["ca.pem", "client.pem"] {
            fs::copy(s.dir().join(name), dir.join(name))?;
            fs::set_permissions(dir.join(name), fs::Permissions::from_mode(0o644))?;
        }
        let directory = s.directory.as_ref().context("missing directory")?;
        java_stores(cx.scenario_root(), &dir, directory.image(), image, deadline)?;
        Ok(Self(dir))
    }

    fn path(&self, name: &str) -> String {
        self.0.join(name).display().to_string()
    }

    fn pem(&self) -> Vec<(&'static str, String)> {
        vec![
            ("ldap.ssl.truststore.path", self.path("ca.pem")),
            ("ldap.ssl.keystore.path", self.path("client.pem")),
        ]
    }

    fn java(&self) -> Vec<(&'static str, String)> {
        vec![
            ("ldap.ssl.truststore.path", self.path("trust.jks")),
            ("ldap.ssl.truststore.password", TRUST_PASSWORD.into()),
            ("ldap.ssl.keystore.path", self.path("client.p12")),
            ("ldap.ssl.keystore.password", KEY_PASSWORD.into()),
        ]
    }

    /// The group settings equal those of the roles.
    fn trino(
        &self,
        cx: &ScenarioContext,
        s: &State,
        name: &str,
        image: &str,
        settings: Settings,
        deadline: Instant,
    ) -> Result<ReferenceTrino> {
        let text: String = provider(s, PLAIN, settings)
            .into_iter()
            .chain([("ldap.allow-insecure", "true".to_owned())])
            .map(|(key, value)| {
                let value = value
                    .replace("127.0.0.1", "auth.test")
                    .replace("${ENV:AUTH_LOOKUP_PASSWORD}", LOOKUP_PASSWORD);
                format!("{key}={value}\n")
            })
            .collect();
        let file = self.0.join(format!("{name}.properties"));
        fs::write(&file, text)?;
        ReferenceTrino::start(cx.scenario_root(), image, &file, deadline)
    }
}

type Groups = BTreeMap<&'static str, BTreeSet<String>>;

pub(super) fn current_groups(client: &TrinoClient, user: &str) -> Result<BTreeSet<String>> {
    let mut rows = Vec::new();
    for page in client.execute("SELECT current_user, current_groups()")? {
        if let Some(data) = page.assert_success()?["data"].as_array() {
            rows.extend(data.iter().cloned());
        }
    }
    let [row] = rows.as_slice() else {
        anyhow::bail!("expected one identity row, observed {rows:?}")
    };
    ensure!(row[0] == user, "unexpected current user {row}");
    serde_json::from_value(row[1].clone()).context("decode current_groups")
}

fn observe(client: impl Fn(&str) -> Result<TrinoClient>) -> Result<Groups> {
    USERS
        .into_iter()
        .map(|user| {
            let client = client(user)?;
            let groups = current_groups(&client, user)
                .with_context(|| format!("groups of {user} on {}", client.base()))?;
            Ok((user, groups))
        })
        .collect()
}

pub(super) fn client(
    cx: &ScenarioContext,
    s: &State,
    cluster_port: u16,
    user: &str,
    label: &str,
) -> Result<TrinoClient> {
    Ok(TrinoClient::at_origin(
        &format!("https://auth.test:{cluster_port}"),
        user,
        cx.deadline(),
        &cx.scenario_root().join(format!("{label}-{user}")),
        Some((
            &fs::read(s.dir().join("ca.pem"))?,
            ([127, 0, 0, 1], cluster_port).into(),
        )),
    )?
    .with_session(&[("authorization", &basic(user))]))
}

/// One deployment of each engine.
struct Pair<'a> {
    cx: &'a ScenarioContext,
    s: &'a State,
    port: u16,
    trino: &'a ReferenceTrino,
    label: &'a str,
}

impl Pair<'_> {
    fn nova(&self, user: &str) -> Result<TrinoClient> {
        client(self.cx, self.s, self.port, user, self.label)
    }

    fn stock(&self, user: &str) -> Result<TrinoClient> {
        let evidence = self
            .cx
            .scenario_root()
            .join(format!("trino-{}-{user}", self.label));
        self.trino.client(user, &evidence, self.cx.deadline())
    }

    fn compare(&self) -> Result<Groups> {
        let expected = observe(|user| self.stock(user))?;
        let actual = observe(|user| self.nova(user))?;
        ensure!(
            actual == expected,
            "{}: groups differ from Trino 484: {actual:?}, expected {expected:?}",
            self.label
        );
        ensure!(expected["erin"].is_empty() && expected["ghost"].is_empty());
        Ok(expected)
    }
}

pub(super) fn run(cx: &mut ScenarioContext, s: &State) -> Result<()> {
    let end = cx.deadline();
    let image = cx
        .reference()
        .trino_image
        .as_ref()
        .context("missing reference Trino")?;
    ensure!(image.version == "484");
    let image = image.bound_id()?.to_owned();
    let shared = Shared::new(cx, s, &image, end)?;
    let proxies = [&s.proxies[SECURE], &s.proxies[PLAIN]];

    let trino = shared.trino(cx, s, "member-of", &image, MEMBER_OF, end)?;
    let pair = Pair {
        port: cx.trino_port(),
        cx,
        s,
        trino: &trino,
        label: "member-of",
    };
    let normal = pair.compare()?;
    ensure!(
        normal["alice"].contains("Smith, John")
            && normal["alice"].contains("Multi2")
            && normal["alice"].len() == 5
            && normal["carol"].len() == 2,
        "the directory did not exercise the expected names: {normal:?}"
    );
    let member_of = format!("{normal:?}");

    // The directory itself refuses the changed password.
    for proxy in proxies {
        proxy.reject_bind(Some("lookup"));
    }
    for client in [pair.stock("alice")?, pair.nova("alice")?] {
        let response = client.submit("SELECT 1")?;
        ensure!(
            response.status == 500
                && String::from_utf8_lossy(&response.body)
                    .contains("Access Denied: Invalid credentials"),
            "{} answered a submission with {}",
            client.base(),
            response.status
        );
        let metrics = client.get(&format!("{}/metrics", client.base()))?;
        ensure!(
            metrics.status == 403,
            "{} answered management with {}",
            client.base(),
            metrics.status
        );
    }
    for proxy in proxies {
        proxy.reject_bind(None);
    }
    pair.compare()?;

    for proxy in proxies {
        proxy.offline(true);
    }
    let offline = pair.compare()?;
    ensure!(offline.values().all(BTreeSet::is_empty));
    for proxy in proxies {
        proxy.offline(false);
    }
    pair.compare()?;
    trino.close()?;
    ensure!(
        logs(cx.handle())?[0].contains("LDAP group lookup failed"),
        "missing directory failure in the coordinator log"
    );
    cx.action(format!("Matched Trino 484 for memberOf names {member_of}, refused lookup credentials and an unreachable directory"));

    for (label, settings, stores) in [
        ("search", SEARCH, shared.java()),
        ("wrong-filter", WRONG_FILTER, shared.pem()),
    ] {
        let mut groups = provider(s, SECURE, settings);
        groups.extend(stores);
        let trino = shared.trino(cx, s, label, &image, settings, end)?;
        let mut observed = Groups::new();
        peer(cx, label, deployment(s, &groups), |cluster| {
            let pair = Pair {
                port: cluster.runtime().fe_trino_port,
                cx,
                s,
                trino: &trino,
                label,
            };
            let binds = proxies.map(|proxy| proxy.binds("lookup"));
            observed = pair.compare()?;
            // An empty result must come from an answered lookup, not from silence.
            for (proxy, before) in proxies.iter().zip(binds) {
                ensure!(proxy.binds("lookup") > before, "{label}: missing lookup");
            }
            for log in logs(cluster)? {
                for secret in [LOOKUP_PASSWORD, TRUST_PASSWORD, KEY_PASSWORD] {
                    ensure!(!log.contains(secret), "directory secret in a role log");
                }
            }
            Ok(())
        })?;
        trino.close()?;
        if label == "search" {
            ensure!(
                observed["alice"] == ["TRINO_ANALYSTS".to_owned()].into()
                    && observed["carol"].len() == 2,
                "unexpected reference names {observed:?}"
            );
        } else {
            ensure!(observed.values().all(BTreeSet::is_empty));
        }
        cx.action(format!("Matched Trino 484 for {label}: {observed:?}"));
    }
    Ok(())
}
