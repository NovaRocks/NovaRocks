// SPDX-License-Identifier: Apache-2.0

//! Count binary HMS requests across statements. Each catalog points to the
//! same endpoint and names, but the two partitions can expose different data.
use super::{
    connector::require_three_backends,
    hive_iceberg_fixture::{Entry, database, declaration, lookup},
    hive_scan_fixture::{Fixture, Reply, details, names, part, table},
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{fs, path::Path, sync::Mutex};

#[derive(Default)]
pub(super) struct HiveHmsCache(Mutex<Option<Fixture>>);
const ALL: &[&str] = &["table", "names", "details p=007,p=7"];
const PARTITIONS: &[&str] = &["names", "details p=007,p=7"];

fn definition() -> Reply {
    table(&[("amount", "bigint")], &[("p", "int")], false)
}
fn absent() -> Vec<Reply> {
    let user = definition().user;
    vec![
        Reply {
            tag: "table".into(),
            ..lookup(user, "items", Entry::Absent)
        },
        database(user, "@east#sales"),
    ]
}
fn available(first: &str) -> Vec<Reply> {
    let both = ["p=007", "p=7"];
    vec![
        definition(),
        names(&both),
        details(
            &both,
            &[
                part("007", first, true),
                part("7", "s3://current/stable", true),
            ],
        ),
    ]
}

impl Scenario for HiveHmsCache {
    fn name(&self) -> &'static str {
        "connector/hive-hms-cache"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "catalog.lifecycle",
            secondary: &[
                "catalog.planning",
                "role.configuration",
                "object-storage",
                "query.result",
            ],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let rules = root.join("cache-rules.json");
        fs::write(
            &rules,
            serde_json::to_vec(&json!({"schemas":[],"tables":[
            {"user":"blocked","privileges":[]},{"privileges":["SELECT"]}
        ],"procedures":[]}))?,
        )?;
        let (fixture, launch) = Fixture::start_with(root, |base| {
            [
                "cached",
                "other",
                "partial_cache",
                "negative",
                "retry_missing",
                "retry_failure",
            ]
            .into_iter()
            .map(|name| {
                let mut catalog = base.clone();
                catalog.name = name.into();
                let properties = &mut catalog.properties;
                properties.insert("hive.metastore-cache-ttl".into(), "1h".into());
                match name {
                    "partial_cache" => {
                        properties.insert(
                            "hive.metastore-cache.cache-partitions".into(),
                            "false".into(),
                        );
                    }
                    "retry_missing" => {
                        properties
                            .insert("hive.metastore-cache.cache-missing".into(), "false".into());
                    }
                    "cached" => {
                        properties.insert("hive.security".into(), "file".into());
                        properties
                            .insert("security.config-file".into(), rules.display().to_string());
                    }
                    _ => {}
                }
                catalog
            })
            .collect()
        })?;
        *self.0.lock().unwrap() = Some(fixture);
        Ok(launch)
    }
    fn teardown(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let fixtures = self.0.lock().unwrap();
        let f = fixtures.as_ref().context("missing metastore fixture")?;
        let actor = |user: &str| {
            TrinoClient::new(
                cx.trino_port(),
                user,
                cx.deadline(),
                &cx.scenario_root().join(user),
            )
        };
        let reader = actor("reader")?;
        let blocked = actor("blocked")?;
        f.put_amounts("before/data.parquet", &[10])?;
        f.put_amounts("after/data.parquet", &[20])?;
        f.put_amounts("stable/data.parquet", &[2])?;
        let before = "s3://current/before";
        let after = "s3://current/after";
        let mut log = Vec::new();
        let mut read = |actor: &TrinoClient,
                        catalog: &str,
                        replies: Vec<Reply>,
                        expected: Value,
                        calls: &[&str]|
         -> Result<()> {
            let sql = format!("SELECT sum(amount) FROM {catalog}.sales.items");
            f.install(replies);
            let actual = if expected.is_string() {
                let pages = actor.execute(&sql)?;
                let last = pages.last().context("missing terminal page")?;
                ensure!(
                    last.next_uri()?.is_none(),
                    "expected terminal error for {sql}"
                );
                let error = last.json()?["error"].clone();
                ensure!(error.is_object(), "{sql} returned no error");
                error["errorName"].clone()
            } else {
                let rows = query(actor, &sql)
                    .with_context(|| format!("{sql} calls {:?}", f.observed()))?
                    .1;
                ensure!(rows.len() == 1, "{sql} returned {rows:?}");
                rows[0][0].clone()
            };
            let observed = f.observed();
            log.push(json!({"catalog":catalog,"result":actual,"hms":observed}));
            ensure!(
                observed == calls && actual == expected,
                "{sql} got {actual} {observed:?}, expected {expected} {calls:?}"
            );
            Ok(())
        };
        let result = (|| -> Result<()> {
            cx.action("read a changed partition location with and without shared metadata");
            read(&reader, "shop", available(before), json!(12), ALL)?;
            read(&reader, "shop", available(after), json!(22), ALL)?;
            read(&reader, "cached", available(before), json!(12), ALL)?;
            read(&reader, "cached", available(after), json!(12), &[])?;
            read(&reader, "other", available(after), json!(22), ALL)?;
            let count = f.storage.request_count();
            read(
                &blocked,
                "cached",
                available(before),
                json!("PERMISSION_DENIED"),
                &[],
            )?;
            ensure!(
                count == f.storage.request_count(),
                "denied query accessed data"
            );
            read(&reader, "partial_cache", available(before), json!(12), ALL)?;
            read(
                &reader,
                "partial_cache",
                available(after),
                json!(22),
                PARTITIONS,
            )?;
            cx.action("separate explicit absence from a failed HMS transport");
            read(
                &reader,
                "negative",
                absent(),
                json!("TABLE_NOT_FOUND"),
                &["table", "database"],
            )?;
            read(
                &reader,
                "negative",
                available(after),
                json!("TABLE_NOT_FOUND"),
                &[],
            )?;
            read(
                &reader,
                "retry_missing",
                absent(),
                json!("TABLE_NOT_FOUND"),
                &["table", "database"],
            )?;
            read(&reader, "retry_missing", available(after), json!(22), ALL)?;
            read(
                &reader,
                "retry_failure",
                vec![Reply {
                    answer: vec![],
                    ..definition()
                }],
                json!("REMOTE_TASK_ERROR"),
                &["table"],
            )?;
            read(&reader, "retry_failure", available(after), json!(22), ALL)
        })();
        fs::write(
            cx.scenario_root().join("cache.json"),
            serde_json::to_vec_pretty(&log)?,
        )?;
        result
    }
}
