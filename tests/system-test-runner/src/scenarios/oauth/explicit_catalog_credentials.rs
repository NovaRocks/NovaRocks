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

//! Check the authority seen by each independent catalog, not just the SQL user.
use super::rest_fixture::{Event, ObjectGrant, RestFixture};
use crate::scenario::{ScenarioContext, ScenarioLaunchConfig};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::vended_rest_catalog::{StorageRoute, StorageScope};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use serde_json::json;
use std::{collections::BTreeMap, fs, path::Path};
use uuid::Uuid;

pub(super) const SOURCE: &str = file!();

pub(super) fn configure(dir: &Path, launch: &mut ScenarioLaunchConfig) -> Result<()> {
    let rules = dir.join("rules.json");
    fs::write(
        &rules,
        serde_json::to_vec(&json!({
            "impersonation": [{"original_user":"alice","new_user":"reporter","allow":true}]
        }))?,
    )?;
    let access = dir.join("access.properties");
    fs::write(
        &access,
        format!(
            "access-control.name=file\nsecurity.config-file={}\n",
            rules.display()
        ),
    )?;
    for role in [RoleTarget::Fe, RoleTarget::AllBe] {
        launch.config_overlay.set(
            role,
            RoleFile::Config,
            "access-control.config-files",
            access.display().to_string(),
        );
    }
    Ok(())
}

fn loaded(events: &[Event], name: &str, reader: Option<&str>, status: u16) -> bool {
    events.iter().any(|e| {
        e.operation == "load_table"
            && e.object.as_deref() == Some(name)
            && e.user.as_deref() == reader
            && e.status == status
            && e.role == Some(0)
    })
}

pub(super) fn verify(
    cx: &ScenarioContext,
    dir: &Path,
    catalogs: &BTreeMap<String, RestFixture>,
    run: impl Fn(&str) -> Result<()>,
) -> Result<()> {
    let image = cx
        .reference()
        .trino_image
        .as_ref()
        .context("missing Trino 484 image")?;
    ensure!(image.version == "484", "expected Trino 484");
    fs::write(dir.join("image"), image.bound_id()?)?;
    let jar = cx
        .reference()
        .trino_jdbc_driver
        .as_ref()
        .context("missing JDBC artifact")?;
    fs::copy(&jar.path, dir.join("driver.jar"))?;
    let mut inputs = BTreeMap::new();
    for (label, kind) in [
        ("east", "token"),
        ("west", "token"),
        ("client", "credential"),
        ("id", "urn:ietf:params:oauth:token-type:id_token"),
        ("access", "urn:ietf:params:oauth:token-type:access_token"),
    ] {
        let nonce = Uuid::now_v7().to_string();
        let value = if kind == "credential" {
            format!("reader:{nonce}:suffix")
        } else {
            nonce
        };
        for fixture in catalogs.values() {
            fixture.register_explicit(kind, &value, label);
        }
        inputs.insert(label, value);
    }
    fs::write(dir.join("explicit.json"), serde_json::to_vec(&inputs)?)?;
    for name in ["peruser", "cacheduser", "stockuser", "stockcacheduser"] {
        catalogs[name].deny_access("west", "east_notes", true);
    }
    let load = &catalogs["loaduser"];
    let prefix = load.storage().scopes("orders")[0]
        .prefix
        .clone()
        .context("missing warehouse scope")?;
    load.storage().set_scopes(
        "orders",
        vec![StorageScope::new(&prefix, StorageRoute::Load)],
    );
    run("start")?;
    run("explicit-transport")?;
    ensure!(
        catalogs
            .values()
            .all(|f| f.events().iter().all(|e| e.object.is_none())),
        "unexpected catalog operation before seed"
    );
    run("explicit-seed")?;
    for name in ["anonymoususer", "stockanonymoususer"] {
        let f = &catalogs[name];
        run(&format!("explicit-anonymous-{name}"))?;
        let events = f.events();
        ensure!(
            loaded(&events, "orders", None, 200) && events.iter().all(|e| e.phase == "anonymous"),
            "unexpected OAuth activity with anonymous security"
        );
        let cut = events.len();
        run(&format!("explicit-conflict-{name}"))?;
        ensure!(
            f.events()[cut..].iter().all(|e| e.object.is_none()),
            "conflict reached anonymous table"
        );
    }
    for name in ["peruser", "stockuser"] {
        let user = &catalogs[name];
        let before = user.events().len();
        run(&format!("explicit-matrix-{name}"))?;
        let events = user.events();
        let selected = &events[before..];
        for label in ["east", "west", "client", "id", "access", "alice"] {
            ensure!(
                loaded(selected, "orders", Some(label), 200),
                "missing {label} reader on {name}"
            );
        }
        ensure!(
            loaded(selected, "east_notes", Some("west"), 403)
                && loaded(selected, "east_notes", Some("east"), 200),
            "missing independent permissions on {name}"
        );
        for label in ["client", "id", "access"] {
            ensure!(
                selected.iter().any(|e| e.operation == "explicit_grant"
                    && e.user.as_deref() == Some(label)
                    && e.status == 200
                    && e.scope == Some("override")
                    && e.audience == Some("default")
                    && e.resource == Some("default")),
                "wrong inherited parameters for {label} on {name}"
            );
        }
        let before = user.events().len();
        run(&format!("explicit-conflict-{name}"))?;
        ensure!(
            !user.events()[before..]
                .iter()
                .any(|e| e.object.is_some() || e.operation == "explicit_grant"),
            "conflicting subject reached a catalog"
        );
        let other = if name == "peruser" {
            "shared"
        } else {
            "stockshared"
        };
        ensure!(
            loaded(&catalogs[other].events(), "orders", None, 200),
            "NONE used a user grant"
        );
    }
    for name in ["peruser", "cacheduser", "stockuser", "stockcacheduser"] {
        let fixture = &catalogs[name];
        for order in ["first", "last"] {
            let before = fixture.events().len();
            run(&format!("explicit-{order}-{name}"))?;
            let events = fixture.events();
            let seen = &events[before..];
            // Observe Trino's actual cache usage separately from the native requirement.
            if !name.starts_with("stock") {
                ensure!(
                    loaded(seen, "orders", Some("east"), 200)
                        && loaded(seen, "east_notes", Some("alice"), 200)
                        && loaded(seen, "orders", Some("bob"), 200),
                    "definer inherited input on {name}"
                );
                for label in ["east", "alice"] {
                    let start = fixture.events().len();
                    fixture.deny_access(label, "orders", true);
                    run(&format!("explicit-refuse-{order}-{name}"))?;
                    fixture.deny_access(label, "orders", false);
                    ensure!(
                        loaded(&fixture.events()[start..], "orders", Some(label), 403),
                        "authority skipped on {name}"
                    );
                }
            }
        }
    }
    for client in ["cli", "jdbc"] {
        for label in ["east", "client"] {
            let user = &catalogs["peruser"];
            let before = user.events().len();
            run(&format!("explicit-{client}-{label}"))?;
            let events = user.events();
            let accesses = &events[before..];
            ensure!(
                loaded(accesses, "orders", Some(label), 200)
                    && accesses
                        .iter()
                        .filter(|e| e.operation == "load_table")
                        .all(|e| e.user.as_deref() == Some(label)),
                "official client changed external reader"
            );
        }
    }
    let first = catalogs["peruser"].events().len();
    let second = catalogs["cacheduser"].events().len();
    run("explicit-cross")?;
    ensure!(
        loaded(
            &catalogs["peruser"].events()[first..],
            "orders",
            Some("east"),
            200
        ) && loaded(
            &catalogs["cacheduser"].events()[second..],
            "east_notes",
            Some("east"),
            200
        ),
        "missing independent external readers"
    );
    run("explicit-materialized")?;
    run("explicit-independent")?;
    ensure!(
        load.storage().files().iter().any(|file| file.data
            && file.matched
            && file.user.as_deref() == Some("alice")
            && file.role.is_some_and(|role| role > 0)),
        "an unused key prevented role-local load-table authorization"
    );
    let before = load.events().len();
    let cut = load.storage().files().len();
    run("explicit-delegation")?;
    let events = load.events();
    ensure!(
        loaded(&events[before..], "orders", Some("east"), 200)
            && events[before..]
                .iter()
                .all(|e| e.role.is_none_or(|r| r == 0)),
        "private grant left the coordinator"
    );
    ensure!(
        !load.storage().files()[cut..].iter().any(|file| file.data),
        "data access despite private grant"
    );
    verify_storage(catalogs, &prefix, &run)?;
    let user = &catalogs["peruser"];
    let before = user.events().len();
    user.object_grant("orders", ObjectGrant::Direct);
    user.deny_commit("orders", true);
    run("explicit-reject-write")?;
    user.deny_commit("orders", false);
    user.object_grant("orders", ObjectGrant::Inherit);
    let events = user.events();
    ensure!(
        events[before..]
            .iter()
            .filter(|e| e.phase == "table"
                && e.operation == "commit_table"
                && e.user.as_deref() == Some("east")
                && e.status == 403)
            .count()
            == 1,
        "missing original write refusal"
    );
    run("explicit-verify-write")?;
    Ok(())
}

fn verify_storage(
    catalogs: &BTreeMap<String, RestFixture>,
    prefix: &str,
    run: &impl Fn(&str) -> Result<()>,
) -> Result<()> {
    let endpoint = &catalogs["endpoint"];
    let storage = endpoint.storage();
    storage.set_scopes(
        "orders",
        vec![StorageScope::new(prefix, StorageRoute::Absolute)],
    );
    run("explicit-endpoint")?;
    ensure!(
        endpoint
            .events()
            .iter()
            .any(|e| e.operation == "credentials"
                && e.status == 200
                && e.role.is_some_and(|r| r > 0)
                && e.user.is_none()),
        "missing independent worker GET"
    );
    for role in 1..=crate::scenarios::connector::ACCEPTANCE_WORKERS {
        storage.deny("orders", role, true);
    }
    let start = endpoint.events().len();
    run("explicit-reject-get")?;
    ensure!(
        endpoint.events()[start..]
            .iter()
            .any(|e| e.operation == "credentials"
                && e.status == 403
                && e.role.is_some_and(|r| r > 0)),
        "missing actual endpoint rejection"
    );
    for role in 1..=crate::scenarios::connector::ACCEPTANCE_WORKERS {
        storage.deny("orders", role, false);
    }
    storage.set_scopes(
        "orders",
        vec![StorageScope::new(prefix, StorageRoute::FeOnly)],
    );
    let start = endpoint.events().len();
    run("explicit-fe-only")?;
    ensure!(
        !endpoint.events()[start..]
            .iter()
            .any(|e| e.operation == "credentials" && e.role.is_some_and(|r| r > 0)),
        "worker attempted a private endpoint"
    );
    storage.set_stage_scopes(
        "missing_endpoint",
        vec![StorageScope::new(prefix, StorageRoute::Load)],
    );
    run("explicit-stage")?;
    ensure!(
        endpoint
            .events()
            .iter()
            .any(|e| e.operation == "stage_table"
                && e.status == 200
                && e.object.as_deref() == Some("missing_endpoint"))
            && !storage
                .files()
                .iter()
                .any(|file| file.table.as_deref() == Some("missing_endpoint") && file.data),
        "unexpected staged write"
    );
    let stock = &catalogs["stockfileuser"];
    stock.object_grant("orders", ObjectGrant::Direct);
    for mode in ["root", "prefix", "inherit"] {
        let mut scope = if mode == "root" {
            StorageScope::root(StorageRoute::Absolute)
        } else {
            StorageScope::new(prefix, StorageRoute::Relative)
        };
        scope.ttl = Some(std::time::Duration::from_millis(500));
        scope.prefix_token = mode == "prefix";
        scope.credential_only = mode == "inherit";
        stock.storage().set_scopes("orders", vec![scope]);
        let start = stock.events().len();
        run("explicit-stockfileuser")?;
        let events = stock.events();
        let requests = &events[start..];
        let expected = if mode == "prefix" { "prefix" } else { "table" };
        ensure!(
            loaded(requests, "orders", Some("east"), 200)
                && requests.iter().any(|e| e.operation == "credentials"
                    && e.status == 200
                    && e.phase == expected
                    && e.user.as_deref() == Some("east")),
            "wrong file authorization for {mode}"
        );
    }
    Ok(())
}
