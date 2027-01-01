// SPDX-License-Identifier: Apache-2.0

//! Resolve the same authored names through two independently installed catalogs.
use super::{
    connector::require_three_backends,
    hive_iceberg_fixture::{
        Entry, NAMED, ROOT, UUID, database, declaration, lookup, put, snapshots,
    },
    hive_scan_fixture::{Fixture, details, names, part, table},
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::Path, sync::Mutex};

const SHOP: &str = "warehouse_reader";
const FORWARD: &str = "SELECT sum(amount) FROM warehouse.sales.refunds";
const REVERSE: &str = "SELECT sum(amount) FROM accounting.sales.items";

#[derive(Default)]
pub(super) struct Redirection(Mutex<Option<Fixture>>);

fn result(actor: &TrinoClient, sql: &str, expected: i64) -> Result<()> {
    let rows = query(actor, sql)?.1;
    ensure!(
        rows == [json!([expected])],
        "{sql}: expected {expected}, got {rows:?}"
    );
    Ok(())
}

fn reject(actor: &TrinoClient, sql: &str, expected: &str) -> Result<Value> {
    let pages = actor.execute(sql)?;
    let page = pages.last().context("missing response")?;
    let error = page.json()?["error"].clone();
    ensure!(
        page.next_uri()?.is_none() && error["errorName"] == expected,
        "{sql}: expected {expected}, got {error}"
    );
    if expected == "TABLE_REDIRECTION_ERROR" {
        ensure!(
            error["errorCode"] == 104 && error["errorType"] == "USER_ERROR",
            "wrong redirection failure: {error}"
        );
    }
    Ok(error)
}

impl Scenario for Redirection {
    fn name(&self) -> &'static str {
        "connector/hive-redirection"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.planning")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, mut launch) = Fixture::start_with(root, |shop| {
            let mut warehouse = shop.clone();
            warehouse.name = "warehouse".into();
            warehouse
                .properties
                .insert("hive.iceberg-catalog-name".into(), "accounting".into());
            let mut ice = shop.clone();
            ice.name = "accounting".into();
            let p = &mut ice.properties;
            p.insert("connector.name".into(), "iceberg".into());
            p.insert("iceberg.catalog.type".into(), "hive_metastore".into());
            p.insert("hive.metastore.username".into(), NAMED.into());
            p.insert("iceberg.hive-catalog-name".into(), "warehouse".into());
            ice.extension = Some(BTreeMap::from([(
                "hms.warehouse".into(),
                "s3://warehouse".into(),
            )]));
            vec![warehouse, ice]
        })?;
        let rules = root.join("visibility.json");
        fs::write(
            &rules,
            serde_json::to_vec(&json!({
                "system_information":[{"allow":["read"]}],
                "tables":[
                    {"user":"orders_only","catalog":"accounting","privileges":[]},
                    {"user":"refunds_only","catalog":"warehouse","privileges":[]},
                    {"user":"masked","catalog":"accounting","table":"refunds","privileges":["SELECT"],"columns":[{"name":"amount","mask":"CAST(4 AS BIGINT)"}]},
                    {"privileges":["SELECT"]}
                ]
            }))?,
        )?;
        let policy = root.join("visibility.properties");
        fs::write(
            &policy,
            format!(
                "access-control.name=file\nsecurity.config-file={}\n",
                rules.display()
            ),
        )?;
        launch.config_overlay.set(
            RoleTarget::Fe,
            RoleFile::Config,
            "access-control.config-files",
            policy.display().to_string(),
        );
        *self.0.lock().unwrap() = Some(fixture);
        Ok(launch)
    }
    fn teardown(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let dir = cx.scenario_root().canonicalize()?;
        let port = cx.trino_port();
        let deadline = cx.deadline();
        let client = |user: &str| TrinoClient::new(port, user, deadline, &dir.join(user));
        let actor = client("reader")?;
        let lock = self.0.lock().unwrap();
        let f = lock.as_ref().context("missing redirection fixture")?;
        f.runtime
            .block_on(snapshots(&f.storage, &dir, "refunds", UUID, &[2, 5]))?;
        put(
            &f.storage,
            "sales/items.parquet",
            f.storage
                .object_snapshot_for_test()
                .into_iter()
                .find(|o| o.key == "refunds/part1.parquet")
                .context("source data")?
                .bytes,
        )?;
        let pointer = format!("{ROOT}/v2.metadata.json");
        let publish = |entry: Entry<'_>| {
            f.install(vec![
                lookup(SHOP, "refunds", Entry::Iceberg(Some(&pointer))),
                lookup(NAMED, "refunds", entry),
                table(&[("amount", "bigint")], &[], false),
                lookup(NAMED, "items", Entry::Foreign),
                database(SHOP, "@east#sales"),
                database(NAMED, "@east#sales"),
            ])
        };
        publish(Entry::Iceberg(Some(&pointer)));
        cx.action("check disabled, configured, and session-selected destinations");
        let direct = "SELECT sum(amount) FROM shop.sales.refunds";
        reject(&actor, direct, "NOT_SUPPORTED")?;
        result(
            &actor.with_session(&[("x-trino-session", "shop.iceberg_catalog_name=accounting")]),
            direct,
            7,
        )?;
        result(
            &actor,
            "SELECT sum(amount) FROM accounting.sales.refunds",
            7,
        )?;
        result(&actor, FORWARD, 7)?;
        result(&actor, REVERSE, 2)?;
        result(
            &actor,
            "SELECT sum(r.amount) FROM warehouse.sales.refunds FOR VERSION AS OF 101 AS r",
            2,
        )?;
        result(
            &actor,
            "SELECT sum(amount) FROM warehouse.sales.refunds FOR VERSION AS OF 'first'",
            2,
        )?;
        result(
            &actor,
            r#"SELECT max(snapshot_id) FROM warehouse.sales."refunds$snapshots""#,
            102,
        )?;
        result(
            &actor,
            "SELECT sum(i.amount+r.amount) FROM accounting.sales.items i CROSS JOIN warehouse.sales.refunds r",
            11,
        )?;
        for name in ["warehouse.sales.refunds", "accounting.sales.items"] {
            let rows = query(&actor, &format!("SHOW COLUMNS FROM {name}"))?.1;
            ensure!(
                rows.len() == 1 && rows[0][0] == "amount" && rows[0][1] == "bigint",
                "{name}: {rows:?}"
            );
            let stats = query(&actor, &format!("SHOW STATS FOR {name}"))?.1;
            ensure!(
                stats.iter().any(|row| row[0] == "amount"),
                "missing target statistics for {name}: {stats:?}"
            );
            let direct = if name == "warehouse.sales.refunds" {
                "accounting.sales.refunds"
            } else {
                "warehouse.sales.items"
            };
            let expected = query(&actor, &format!("SHOW STATS FOR {direct}"))?.1;
            ensure!(
                stats == expected,
                "{name}: expected {expected:?}, got {stats:?}"
            );
            let plan = query(&actor, &format!("EXPLAIN SELECT amount FROM {name}"))?.1;
            ensure!(!plan.is_empty());
        }
        let calls = f.observed();
        ensure!(
            [SHOP, NAMED, "table"]
                .iter()
                .all(|expected| calls.iter().any(|v| v == expected)),
            "{calls:?}"
        );
        cx.action("check the target privileges and mask in both directions");
        let only_orders = client("orders_only")?;
        let only_refunds = client("refunds_only")?;
        result(&only_orders, REVERSE, 2)?;
        result(&only_refunds, FORWARD, 7)?;
        result(&client("masked")?, FORWARD, 8)?;
        let index = f.storage.request_log().len();
        let mut failures = vec![];
        for (client, sql) in [
            (&only_orders, FORWARD),
            (&only_refunds, REVERSE),
            (&only_orders, "SELECT amount FROM accounting.sales.refunds"),
            (&only_refunds, "SELECT amount FROM warehouse.sales.items"),
        ] {
            failures.push(reject(client, sql, "PERMISSION_DENIED")?);
        }
        ensure!(
            f.storage.request_log()[index..]
                .iter()
                .all(|r| !r.path.ends_with(".parquet")),
            "denial opened data files"
        );
        cx.action("separate missing targets, loops, and unsupported terminal versions");
        failures.push(reject(
            &actor,
            "SELECT * FROM accounting.sales.items FOR VERSION AS OF 101",
            "NOT_SUPPORTED",
        )?);
        for target in ["absent", "warehouse"] {
            let property = format!("warehouse.iceberg_catalog_name={target}");
            failures.push(reject(
                &actor.with_session(&[("x-trino-session", &property)]),
                FORWARD,
                "TABLE_REDIRECTION_ERROR",
            )?);
        }
        cx.action("select the Hive partition before opening the object in the other bucket");
        f.put_amounts("run-17/part", &[10, 25])?;
        f.install(vec![
            lookup(NAMED, "items", Entry::Foreign),
            table(&[("amount", "bigint")], &[("ds", "date")], false),
            names(&["ds=2025-12-31", "ds=2026-01-01"]),
            details(
                &["ds=2026-01-01"],
                &[part("2026-01-01", "s3a://current/run-17", true)],
            ),
        ]);
        result(
            &actor,
            "SELECT sum(amount) FROM accounting.sales.items WHERE ds=DATE '2026-01-01'",
            35,
        )?;
        ensure!(f.observed().contains(&"details ds=2026-01-01".to_owned()));
        for entry in [Entry::Absent, Entry::Foreign] {
            publish(entry);
            failures.push(reject(&actor, FORWARD, "TABLE_REDIRECTION_ERROR")?);
        }
        fs::write(
            dir.join("redirect.json"),
            serde_json::to_vec_pretty(
                &json!({"uuid":UUID,"snapshots":[101,102],"calls":calls,"failures":failures}),
            )?,
        )?;
        Ok(())
    }
}
