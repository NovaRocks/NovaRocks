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

//! Each catalog has its own issuer and forwarding S3 endpoint. Compare
//! actual requests accepted by MinIO against the table and role that
//! obtained each grant, independently of the SQL result.

use super::rest_fixture::{ObjectGrant, RestFixture};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::vended_rest_catalog::{StorageRoute, StorageScope};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

pub(super) const SOURCE: &str = file!();

pub(super) fn verify(
    catalogs: &BTreeMap<String, RestFixture>,
    run: impl Fn(&str) -> Result<()>,
) -> Result<()> {
    let user = &catalogs["peruser"];
    let storage = user.storage();
    let shared = catalogs["shared"].storage();
    let prefix = storage.scopes("orders")[0]
        .prefix
        .clone()
        .context("warehouse prefix")?;
    for table in ["orders", "refunds"] {
        storage.set_scopes(table, vec![StorageScope::new(&prefix, StorageRoute::Load)]);
    }
    run("start")?;
    run("files-seed")?;
    let orders = storage.location("orders").context("order table location")?;
    let refunds = storage
        .location("refunds")
        .context("refund table location")?;
    let parent = orders.rsplit_once('/').context("table parent")?.0;
    ensure!(
        refunds.starts_with(parent),
        "fixture tables need a common prefix"
    );
    storage.set_scopes(
        "orders",
        vec![
            StorageScope::new(&prefix, StorageRoute::Load),
            StorageScope::new(parent, StorageRoute::Load),
        ],
    );
    let before = storage.files().len();
    run("files-join")?;
    let files = storage.files();
    let mut readers = BTreeSet::new();
    for (table, scope) in [("orders", 1), ("refunds", 0)] {
        let mut found = false;
        for file in files[before..].iter().filter(|file| {
            file.table.as_deref() == Some(table) && file.data && file.operation == "GET"
        }) {
            ensure!(
                file.scope == Some(scope)
                    && file.matched
                    && file.user.as_deref() == Some("alice")
                    && (200..300).contains(&file.status),
                "unexpected table grant {file:?}"
            );
            readers.insert(file.role.context("unattributed data reader")?);
            found = true;
        }
        ensure!(found, "no signed data read for {table}");
    }
    ensure!(
        !readers.contains(&0) && readers.len() > 1,
        "expected multiple workers"
    );
    storage.revoke("refunds", true);
    let cut = storage.files().len();
    let result = run("files-revoke");
    storage.revoke("refunds", false);
    result?;
    ensure!(
        storage.files()[cut..]
            .iter()
            .any(|f| f.table.as_deref() == Some("refunds") && f.status == 403),
        "rejection did not reach storage"
    );
    let event_start = user.events().len();
    storage.unavailable("refunds", true);
    let result = run("files-unavailable");
    storage.unavailable("refunds", false);
    result?;
    ensure!(
        user.events()[event_start..].iter().any(|event| {
            event.object.as_deref() == Some("refunds")
                && event.operation == "load_table"
                && event.status == 503
        }),
        "the catalog did not observe the unavailable load"
    );
    let event_start = user.events().len();
    let cut = storage.files().len();
    // The scheduler chooses the data reader. All workers see a replacement,
    // while the coordinator continues to observe the original table.
    for role in 1..=crate::scenarios::connector::ACCEPTANCE_WORKERS {
        storage.replace_uuid("refunds", role, true);
    }
    let result = run("files-replaced");
    for role in 1..=crate::scenarios::connector::ACCEPTANCE_WORKERS {
        storage.replace_uuid("refunds", role, false);
    }
    result?;
    ensure!(
        user.events()[event_start..].iter().any(|event| {
            event.object.as_deref() == Some("refunds")
                && event.role.is_some_and(|role| role > 0)
                && event.user.as_deref() == Some("alice")
                && event.operation == "load_table"
                && event.status == 200
        }) && !storage.files()[cut..].iter().any(|file| file.data),
        "expected the worker to reject the new table UUID before file access"
    );
    let cut = storage.files().len();
    run("files-definer")?;
    for user in ["alice", "bob"] {
        ensure!(
            storage.files()[cut..].iter().any(|f| f.data
                && f.operation == "GET"
                && f.user.as_deref() == Some(user)
                && f.matched),
            "missing same-table reader {user}"
        );
    }
    shared.set_scopes(
        "orders",
        vec![
            StorageScope::root(StorageRoute::Absolute),
            StorageScope::new("s3://", StorageRoute::Relative),
            StorageScope::new("s3a://", StorageRoute::Absolute),
        ],
    );
    shared.set_scopes(
        "refunds",
        StorageScope::many(&prefix, 65, StorageRoute::Absolute),
    );
    run("files-many")?;
    for (table, scope) in [("orders", 1), ("refunds", 64)] {
        ensure!(
            shared
                .files()
                .iter()
                .any(|f| f.table.as_deref() == Some(table)
                    && f.scope == Some(scope)
                    && f.data
                    && f.matched
                    && f.role.is_some_and(|role| role > 0)),
            "no worker signature with selected scope for {table}"
        );
    }
    ensure!(
        catalogs["bycredential"]
            .events()
            .iter()
            .any(|e| e.role.is_some_and(|r| r > 0)
                && e.operation == "client_credentials"
                && e.status == 200
                && e.delegation_ok),
        "worker credential grant missing"
    );
    run("files-sets")?;
    let issued = shared.issuances();
    for index in 0..65 {
        ensure!(
            issued
                .iter()
                .any(|e| e.table == format!("part_{index}") && e.role == 0),
            "missing grant for part {index}"
        );
    }
    ensure!(
        shared
            .files()
            .iter()
            .any(|f| f.table.as_deref() == Some("part_64")
                && f.matched
                && f.data
                && f.operation == "GET"),
        "missing signed last-table read"
    );
    shared.set_stage_scopes(
        "copied",
        vec![StorageScope::new(&prefix, StorageRoute::Relative)],
    );
    shared.set_stage_scopes(
        "unusable",
        vec![StorageScope::new(&prefix, StorageRoute::Load)],
    );
    shared.set_stage_scopes(
        "local_only",
        vec![StorageScope::new(&prefix, StorageRoute::FeOnly)],
    );
    let stage_start = shared.files().len();
    run("files-stage")?;
    let events = catalogs["shared"].events();
    for name in ["unusable", "local_only"] {
        ensure!(
            events.iter().any(|e| e.operation == "stage_table"
                && e.object.as_deref() == Some(name)
                && e.status == 200)
                && !events
                    .iter()
                    .any(|e| e.operation == "commit_table" && e.object.as_deref() == Some(name))
                && !shared.files()[stage_start..]
                    .iter()
                    .any(|file| file.table.as_deref() == Some(name) && file.data),
            "incorrect stage, write or publication outcome for {name}"
        );
    }
    ensure!(
        !events.iter().chain(user.events().iter()).any(|e| {
            matches!(e.operation, "create_table" | "stage_table")
                && matches!(e.object.as_deref(), Some("empty" | "no_stage"))
        }),
        "unsupported create reached the catalog"
    );
    ensure!(
        shared.files()[stage_start..]
            .iter()
            .any(|file| file.table.as_deref() == Some("copied")
                && file.data
                && file.operation == "PUT"
                && file.role.is_some_and(|role| role > 0)
                && file.matched
                && (200..300).contains(&file.status)),
        "missing signed worker write to staged target"
    );
    shared.set_scopes(
        "orders",
        vec![StorageScope::new(&prefix, StorageRoute::FeOnly)],
    );
    let before = catalogs["shared"].events().len();
    run("files-restricted")?;
    ensure!(
        !catalogs["shared"].events()[before..]
            .iter()
            .any(|e| e.operation == "credentials" && e.role.is_some_and(|r| r > 0)),
        "worker used an independent endpoint requiring a private coordinator grant"
    );
    let stock = &catalogs["stockshared"];
    for (phase, token, credential) in [
        ("files-root", false, false),
        ("files-prefix", true, false),
        ("files-inherit", false, true),
    ] {
        let mut scope = if phase == "files-root" {
            StorageScope::root(StorageRoute::Absolute)
        } else {
            StorageScope::new(&prefix, StorageRoute::Relative)
        };
        scope.ttl = Some(Duration::from_millis(500));
        scope.prefix_token = token;
        scope.credential_only = credential;
        let table = match phase {
            "files-root" => "orders",
            "files-prefix" => "refunds",
            _ => "batch",
        };
        stock.object_grant(table, ObjectGrant::Direct);
        stock.storage().set_scopes(table, vec![scope]);
        let cut = stock.events().len();
        run(phase)?;
        ensure!(
            stock.events()[cut..]
                .iter()
                .any(|e| e.operation == "credentials"
                    && e.delegation_ok
                    && e.status == 200
                    && e.phase == if token { "prefix" } else { "table" }),
            "missing 484 renewal evidence for {phase}"
        );
    }
    for fixture in catalogs.values() {
        ensure!(
            fixture.storage().files().iter().all(|f| f.matched),
            "unattributed file request"
        );
        ensure!(
            !fixture
                .events()
                .iter()
                .any(|e| e.role.is_some_and(|r| r > 0) && e.operation == "config"),
            "worker contacted config"
        );
    }
    Ok(())
}
