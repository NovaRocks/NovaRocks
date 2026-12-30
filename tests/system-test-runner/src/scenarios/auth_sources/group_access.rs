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

//! Rules, resource groups, view owners and submitted statements use the groups
//! that the directory holds at that moment.
use super::{groups::*, *};
use crate::scenarios::trino_protocol::await_running;
use std::collections::BTreeSet;

const ROLE_TEMPLATE: &str = "tools/ci/fixtures/system-scenarios-base";
const ROLE_FILES: [&str; 3] = [
    "config.properties",
    "node.properties",
    "novarocks.properties",
];
const GROUP: &str = "trino_analysts";

pub(super) fn template_inputs() -> impl Iterator<Item = OwnedInput> {
    ["fe", "be"].into_iter().flat_map(|role| {
        ROLE_FILES.map(|name| OwnedInput {
            path: format!("{ROLE_TEMPLATE}/{role}/{name}"),
            kind: InputKind::Container,
        })
    })
}

pub(super) fn configure(
    s: &mut State,
    root: &Path,
    deadline: Instant,
) -> Result<ScenarioLaunchConfig> {
    s.rest = Some(LocalWarehouseRestFixture::start(root, "groups", deadline)?);
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(ROLE_TEMPLATE);
    let template = root.join("group-roles");
    for role in ["fe", "be"] {
        let dir = template.join(role);
        fs::create_dir_all(&dir)?;
        for name in ROLE_FILES {
            fs::copy(source.join(role).join(name), dir.join(name))?;
        }
    }
    fs::write(
        template.join("fe/resource-groups.properties"),
        "resource-groups.configuration-manager=file\nresource-groups.config-file=etc/resources.json\n",
    )?;
    let group = |name: &str, running: u32| json!({"name": name, "softMemoryLimit": "100%", "hardConcurrencyLimit": running, "maxQueued": 8});
    fs::write(
        template.join("fe/resources.json"),
        serde_json::to_vec_pretty(&json!({
            "rootGroups": [group("analysts", 1), group("other", 8)],
            "selectors": [{"userGroup": GROUP, "group": "analysts"}, {"group": "other"}],
        }))?,
    )?;
    // Only `sales` depends on a group. The other rules name their users.
    fs::write(
        s.dir().join("rules.json"),
        serde_json::to_vec_pretty(&json!({
            "catalogs": [{"user": "admin", "allow": "owner"}, {"allow": "all"}],
            "queries": [{"allow": ["execute", "view", "kill"]}],
            "system_information": [{"user": "alice", "allow": ["read"]}],
            "schemas": [{"user": "admin", "owner": true}, {"user": "carol", "schema": "views", "owner": true}],
            "tables": [
                {"user": "admin", "privileges": ["SELECT", "INSERT", "OWNERSHIP"]},
                {"catalog": "system", "privileges": ["SELECT"]},
                {"user": "carol", "schema": "views", "privileges": ["SELECT", "OWNERSHIP"]},
                {"user": "dana", "schema": "views", "privileges": ["SELECT"]},
                {"group": GROUP, "schema": "sales", "privileges": ["SELECT", "GRANT_SELECT"]},
                {"privileges": []},
            ],
        }))?,
    )?;
    fs::write(
        s.dir().join("access"),
        format!(
            "access-control.name=file\nsecurity.config-file={}\n",
            s.path("rules.json")
        ),
    )?;
    let search: &[_] = &[
        ("ldap.use-group-filter", "true"),
        ("ldap.group-base-dn", "ou=groups,dc=auth,dc=test"),
        ("ldap.group-search-filter", "(cn=trino_*)"),
    ];
    let mut groups = provider(s, 0, search);
    groups.extend(pem_stores(s));
    let mut launch = deployment(s, &groups);
    // One worker has a proxy of its own, so its lookups can be counted.
    launch.config_overlay.set(
        RoleTarget::Be(2),
        RoleFile::GroupProvider,
        "ldap.url",
        s.proxies[1].url(),
    );
    for role in [RoleTarget::Fe, RoleTarget::AllBe] {
        set(&mut launch, role, "catalog.management", "dynamic");
        set(
            &mut launch,
            role,
            "access-control.config-files",
            s.path("access"),
        );
    }
    set(&mut launch, RoleTarget::Fe, "catalog.store", "memory");
    launch.role_template_dir = Some(template);
    Ok(launch)
}

/// All rows, or the error name.
fn query(client: &TrinoClient, sql: &str) -> Result<Result<Vec<serde_json::Value>, String>> {
    let mut rows = Vec::new();
    for page in client.execute(sql)? {
        let page = page.json()?;
        if let Some(name) = page["error"]["errorName"].as_str() {
            return Ok(Err(name.to_owned()));
        }
        rows.extend(page["data"].as_array().into_iter().flatten().cloned());
    }
    Ok(Ok(rows))
}

fn succeed(client: &TrinoClient, sql: &str) -> Result<Vec<serde_json::Value>> {
    query(client, sql)?.map_err(|error| anyhow::anyhow!("{sql} failed with {error}"))
}

fn denied(client: &TrinoClient, sql: &str) -> Result<()> {
    let outcome = query(client, sql)?;
    ensure!(
        outcome == Err("PERMISSION_DENIED".to_owned()),
        "{sql} was not denied: {outcome:?}"
    );
    Ok(())
}

/// The resource group that admitted a statement.
fn admitted(client: &TrinoClient, id: &str) -> Result<serde_json::Value> {
    let rows = succeed(
        client,
        &format!("SELECT resource_group_id FROM system.runtime.queries WHERE query_id = '{id}'"),
    )?;
    ensure!(rows.len() == 1, "query {id} is not listed once: {rows:?}");
    Ok(rows[0][0].clone())
}

pub(super) fn run(cx: &mut ScenarioContext, s: &State) -> Result<()> {
    const ORDERS: &str = "SELECT count(*) FROM lake.sales.orders";
    const TOTALS: &str = "SELECT n FROM lake.views.totals";
    let end = cx.deadline();
    let port = cx.trino_port();
    let actor = |user: &str| client(cx, s, port, user, "access");
    let (admin, alice, carol, dana, erin) = (
        actor("admin")?,
        actor("alice")?,
        actor("carol")?,
        actor("dana")?,
        actor("erin")?,
    );
    let directory = s.directory.as_ref().context("missing directory")?;
    let alice_dn = format!("uid=alice,{BASE}");
    let carol_dn = format!("uid=carol,{PEOPLE}");
    let rest = s.rest.as_ref().context("missing private catalog")?;
    succeed(
        &admin,
        &crate::scenarios::connector::local_rest_catalog_sql("lake", rest),
    )?;
    for sql in [
        "CREATE SCHEMA lake.sales",
        "CREATE SCHEMA lake.views",
        "CREATE TABLE lake.sales.orders AS SELECT 1 AS id UNION ALL SELECT 2",
    ] {
        succeed(&admin, sql)?;
    }

    ensure!(succeed(&alice, ORDERS)? == [json!([2])]);
    denied(&erin, ORDERS)?;
    denied(&dana, ORDERS)?;
    let started = alice.execute("SELECT 1")?;
    let id = started[0].json()?["id"]
        .as_str()
        .context("missing query ID")?
        .to_owned();
    ensure!(admitted(&alice, &id)? == json!(["analysts"]));
    let other = erin.execute("SELECT 1")?;
    let id = other[0].json()?["id"]
        .as_str()
        .context("missing query ID")?
        .to_owned();
    ensure!(admitted(&erin, &id)? == json!(["other"]));
    let first_actions = "Directory groups decided table access and resource group selection";

    succeed(
        &carol,
        "CREATE VIEW lake.views.totals SECURITY DEFINER AS SELECT count(*) AS n FROM lake.sales.orders",
    )?;
    ensure!(succeed(&dana, TOTALS)? == [json!([2])]);
    directory.set_group_member(GROUP, &carol_dn, false, end)?;
    denied(&dana, TOTALS)?;
    directory.set_group_member(GROUP, &carol_dn, true, end)?;
    ensure!(succeed(&dana, TOTALS)? == [json!([2])]);

    // The group admits one statement, so the second waits with its identity.
    let running = alice.submit("SELECT sleep(30)")?;
    let holder = alice.bind_query_details(&running)?;
    let page = alice.get(&running.next_uri()?.context("missing holder page")?)?;
    page.next_uri()?
        .context("the holder did not keep running")?;
    await_running(&holder)?;
    let queued = alice.submit("SELECT current_user, current_groups()")?;
    let waiting = alice.bind_query_details(&queued)?;
    ensure!(waiting.read(None)?.assert_success()?["state"] == "QUEUED");
    directory.set_group_member(GROUP, &alice_dn, false, end)?;
    ensure!(waiting.read(None)?.assert_success()?["state"] == "QUEUED");
    ensure!(alice.delete(holder.uri())?.status == 204);
    let mut rows = Vec::new();
    let mut page = queued;
    loop {
        let result = page.assert_success()?;
        rows.extend(result["data"].as_array().into_iter().flatten().cloned());
        let Some(next) = page.next_uri()? else { break };
        page = alice.get(&next)?;
    }
    ensure!(
        rows == [json!(["alice", [GROUP]])],
        "the queued statement lost its submitted groups: {rows:?}"
    );
    ensure!(current_groups(&alice, "alice")? == BTreeSet::new());
    denied(&alice, ORDERS)?;
    directory.set_group_member(GROUP, &alice_dn, true, end)?;
    ensure!(succeed(&alice, ORDERS)? == [json!([2])]);

    let http = Primary::new(cx.handle(), end)?;
    let own = &s.proxies[1];
    let login = basic("alice");
    let binds = own.binds("lookup");
    http.check(3, &login, 200, &[])?;
    ensure!(
        own.binds("lookup") > binds,
        "the worker did not ask its directory"
    );
    http.check(3, &basic("erin"), 403, &[])?;
    own.reject_bind(Some("lookup"));
    http.check(3, &login, 403, &[])?;
    http.check(1, &login, 200, &[])?;
    own.reject_bind(None);
    http.check(3, &login, 200, &[])?;
    cx.action(first_actions);
    cx.action("A definer view followed its owner's current groups, while a queued statement kept its submitted groups");
    cx.action("A worker looked up groups with its own settings and refused management when its credentials were refused");
    Ok(())
}
