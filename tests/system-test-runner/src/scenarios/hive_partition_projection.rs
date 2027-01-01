// SPDX-License-Identifier: Apache-2.0

//! No partition records are available to the four projected dimensions.
use super::{
    connector::require_three_backends,
    hive_scan_fixture::{Fixture, declaration, names, table_with},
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
pub(super) struct HivePartitionProjection(Mutex<Option<Fixture>>);

const DATA: &[(&str, &str)] = &[("amount", "bigint")];
const KEYS: &[(&str, &str)] = &[
    ("region", "string"),
    ("seq", "int"),
    ("ds", "date"),
    ("tenant", "string"),
];
const PROPERTIES: &[(&str, &str)] = &[
    ("projection.enabled", "true"),
    ("projection.region.type", "enum"),
    ("projection.region.values", " cn, us,cn "),
    ("projection.seq.type", "integer"),
    ("projection.seq.range", "1,2147483647"),
    ("projection.seq.interval", "2"),
    ("projection.seq.digits", "2"),
    ("projection.ds.type", "date"),
    ("projection.ds.format", "yyyy/MM/dd"),
    ("projection.ds.range", "2024/02/28,2024/03/01"),
    ("projection.tenant.type", "injected"),
    (
        "storage.location.template",
        "s3://target/${region}/${seq}/${ds}/${tenant}/",
    ),
];
const FILTER: &str = "region='cn' AND seq BETWEEN 2 AND 4 AND ds=DATE '2024-02-29'";

fn invalid(actor: &TrinoClient, sql: &str) -> Result<Value> {
    let pages = actor.execute(sql)?;
    let last = pages.last().context("missing terminal page")?;
    let error = last.json()?["error"].clone();
    ensure!(
        last.next_uri()?.is_none()
            && error["errorName"] == "INVALID_COLUMN_PROPERTY"
            && error["errorCode"] == 39
            && error["errorType"] == "USER_ERROR",
        "{sql}: {error}"
    );
    ensure!(
        !error.to_string().contains("s3://"),
        "leaked projection location"
    );
    Ok(error)
}

impl Scenario for HivePartitionProjection {
    fn name(&self) -> &'static str {
        "connector/hive-partition-projection"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "catalog.planning",
            secondary: &["optimizer.predicate", "object-storage", "query.result"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = Fixture::start_with(root, |base| {
            [
                ("exact", 2, 2),
                ("replay", 2, 1),
                ("compact", 1, 2),
                ("plain", 2, 2),
            ]
            .into_iter()
            .map(|(name, threshold, eager)| {
                let mut catalog = base.clone();
                catalog.name = name.into();
                catalog.properties.extend([
                    (
                        "hive.domain-compaction-threshold".into(),
                        threshold.to_string(),
                    ),
                    (
                        "hive.max-partitions-for-eager-load".into(),
                        eager.to_string(),
                    ),
                    ("hive.max-partitions-per-scan".into(), "2".into()),
                    (
                        "hive.partition-projection-enabled".into(),
                        (name != "plain").to_string(),
                    ),
                ]);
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
        let f = fixtures.as_ref().context("missing projection fixture")?;
        let actor = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &cx.scenario_root().join("reader"),
        )?;
        let mut checks = Vec::new();
        f.put_amounts_in("target", "cn/03/2024/02/29/a/part", &[11, 24])?;
        f.put_amounts_in("target", "cn/02/2024/02/29/a/part", &[100])?;
        f.put_amounts_in("target", "cn/03/2024/03/01/a/part", &[200])?;
        f.put_amounts_in("warehouse", "sales/tenant=a%2Fb/part", &[12])?;
        f.put_amounts_in("target", "raw/a/b/part", &[13])?;
        let mut mark = 0;
        let mut record =
            |sql: &str, error: Option<Value>, expected: &[&str], lists: usize| -> Result<()> {
                let log = f.storage.request_log();
                let paths = log[mark..]
                    .iter()
                    .map(|r| r.path.as_str())
                    .collect::<Vec<_>>();
                mark = log.len();
                let calls = f.observed();
                checks.push(json!({"sql":sql,"hms":calls,"storage":paths,"error":error}));
                ensure!(calls == expected, "{sql}: {calls:?}");
                ensure!(
                    paths
                        .iter()
                        .filter(|s| matches!(s.trim_end_matches('/'), "/target" | "/warehouse"))
                        .count()
                        == lists,
                    "{sql}: {paths:?}"
                );
                if lists == 0 {
                    ensure!(paths.is_empty(), "{sql}: {paths:?}");
                }
                Ok(())
            };
        let result = (|| -> Result<()> {
            cx.action("read only the projected leap day and retain the missing tenant directory");
            let projected = table_with(DATA, KEYS, false, Some(PROPERTIES));
            for catalog in ["exact", "replay"] {
                f.install(vec![projected.clone()]);
                let sql = format!(
                    "SELECT region,seq,ds,tenant,sum(amount) FROM {catalog}.sales.items WHERE {FILTER} AND tenant IN ('a','b') GROUP BY region,seq,ds,tenant"
                );
                let rows = query(&actor, &sql).with_context(|| sql.clone())?.1;
                ensure!(
                    rows == [json!(["cn", 3, "2024-02-29", "a", 35])],
                    "{sql}: {rows:?}"
                );
                // The empty projected prefix also gets a directory existence check.
                record(&sql, None, &["table"], 3)?;
            }
            cx.action("distinguish the escaped Hive path and an unescaped custom template");
            for (template, total) in [(None, 12), (Some("s3://target/raw/${tenant}/"), 13)] {
                let mut params = vec![
                    ("projection.enabled", "TRUE"),
                    ("projection.tenant.type", "injected"),
                ];
                if let Some(path) = template {
                    params.push(("storage.location.template", path));
                }
                f.install(vec![table_with(
                    DATA,
                    &[("tenant", "string")],
                    false,
                    Some(&params),
                )]);
                let sql = "SELECT tenant,amount FROM shop.sales.items WHERE tenant='a/b'";
                let rows = query(&actor, sql).with_context(|| sql.to_owned())?.1;
                ensure!(rows == [json!(["a/b", total])], "{sql}: {rows:?}");
                record(sql, None, &["table"], 1)?;
            }
            cx.action("reject missing and widened domains before listing or fetching any object");
            for (catalog, predicate) in [
                ("compact", "tenant IN ('a','b')"),
                ("exact", "tenant >= 'a'"),
                ("exact", "true"),
                ("exact", "tenant IS NULL"),
            ] {
                f.install(vec![projected.clone()]);
                let sql = format!(
                    "SELECT amount FROM {catalog}.sales.items WHERE {FILTER} AND {predicate}"
                );
                let error = invalid(&actor, &sql)?;
                ensure!(
                    error["message"]
                        .as_str()
                        .is_some_and(|m| m.contains("tenant")),
                    "{error}"
                );
                record(&sql, Some(error), &["table"], 0)?;
            }
            let sql = "SELECT amount FROM shop.sales.items WHERE tenant='a'";
            let bad = [
                ("projection.enabled", "true"),
                ("projection.tenant.type", "injected"),
                ("storage.location.template", "s3://wrong/no-key/"),
            ];
            let key = [("tenant", "string")];
            f.install(vec![table_with(DATA, &key, false, Some(&bad))]);
            record(sql, Some(invalid(&actor, sql)?), &["table"], 0)?;
            cx.action("ignore projection metadata when disabled and use the empty HMS list");
            for catalog in ["shop", "plain"] {
                let mut params = bad.to_vec();
                if catalog == "shop" {
                    params.push(("trino.partition_projection.ignore", "TRUE"));
                }
                f.install(vec![
                    table_with(DATA, &key, false, Some(&params)),
                    names(&[]),
                ]);
                let sql = format!("SELECT count(*) FROM {catalog}.sales.items");
                let rows = query(&actor, &sql)?.1;
                ensure!(rows == [json!([0])], "{sql}: {rows:?}");
                record(&sql, None, &["table", "names"], 0)?;
            }
            Ok(())
        })();
        fs::write(
            cx.scenario_root().join("partition-projection.json"),
            serde_json::to_vec_pretty(&json!({"checks":checks,"last_calls":f.observed()}))?,
        )?;
        result
    }
}
