// SPDX-License-Identifier: Apache-2.0

//! Partition names and object requests are observed independently of SQL.
use super::{
    connector::require_three_backends,
    hive_scan_fixture::{Fixture, declaration, details, names, part, table},
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use novarocks_cluster_harness::loopback_s3::LoopbackS3Object;
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    sync::{Arc, Mutex},
};

#[derive(Default)]
pub(super) struct HivePartitionAccess(Mutex<Option<Fixture>>);
const NEW: &str = "ds=2026-01-01";
const OLD: &str = "ds=2025-12-31";
const TODAY: &str =
    "SELECT ds,sum(amount) FROM shop.sales.items WHERE ds=DATE '2026-01-01' GROUP BY ds";
const AMOUNT: &[(&str, &str)] = &[("amount", "bigint")];
const DAY: &[(&str, &str)] = &[("ds", "date")];

impl Scenario for HivePartitionAccess {
    fn name(&self) -> &'static str {
        "connector/hive-partition-access"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "catalog.planning",
            secondary: &["object-storage", "query.result"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = Fixture::start(root)?;
        *self.0.lock().unwrap() = Some(fixture);
        Ok(launch)
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let fixtures = self.0.lock().unwrap();
        let f = fixtures
            .as_ref()
            .context("missing Hive partition fixture")?;
        let actor = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &cx.scenario_root().join("reader"),
        )?;
        let put = |path: &str, amounts: &[i64]| -> Result<()> {
            let rows = RecordBatch::try_from_iter([(
                "amount",
                Arc::new(Int64Array::from(amounts.to_vec())) as ArrayRef,
            )])?;
            let mut w = ArrowWriter::try_new(Vec::new(), rows.schema(), None)?;
            w.write(&rows)?;
            f.storage.replace_object_for_test(LoopbackS3Object {
                bucket: "current".into(),
                key: path.into(),
                bytes: w.into_inner()?,
            })
        };
        let reject = |sql: &str| -> Result<Value> {
            let pages = actor.execute(sql)?;
            let last = pages.last().context("missing terminal page")?;
            let error = last.json()?["error"].clone();
            ensure!(
                last.next_uri()?.is_none() && error.is_object(),
                "expected failure: {sql}"
            );
            Ok(error)
        };
        let mut checks = vec![];
        let mut mark = 0;
        let mut record = |name: &str, cause: Option<Value>| {
            let requests = f.storage.request_log();
            checks.push(json!({"query":name,"hms":f.observed(),"error":cause,
                "storage":requests[mark..].iter().map(|r|json!({"path":r.path,"principal":r.credential_key_id,"status":r.status})).collect::<Vec<_>>()}));
            mark = requests.len();
        };
        let narrow = |location: &str| {
            f.install(vec![
                table(AMOUNT, DAY, false),
                names(&[OLD, NEW]),
                details(&[NEW], &[part("2026-01-01", location, true)]),
            ]);
        };
        let result = (|| -> Result<()> {
            cx.action("apply a date equality before requesting storage or partition details");
            put("run-17/part", &[10, 25])?;
            put("run-17/.tmp", &[99])?;
            put("run-17/copy/part", &[99])?;
            narrow("s3a://current/run-17");
            ensure!(query(&actor, TODAY)?.1 == [json!(["2026-01-01", 35])]);
            record("new day", None);
            ensure!(
                f.observed()
                    .iter()
                    .filter(|tag| tag.starts_with("details"))
                    .collect::<Vec<_>>()
                    == ["details ds=2026-01-01"]
            );
            let log = f.storage.request_log();
            ensure!(
                log.iter()
                    .any(|r| r.path == "/current/run-17/part" && r.bytes_written > 0)
            );
            ensure!(log.iter().all(|r| matches!(
                r.path.as_str(),
                "/current" | "/current/" | "/current/run-17/part"
            )));
            narrow("s3a://current/run-17");
            ensure!(
                query(
                    &actor,
                    "SELECT ds FROM shop.sales.items WHERE ds = DATE '2026-01-01'"
                )?
                .1 == [json!(["2026-01-01"]), json!(["2026-01-01"])]
            );
            record("key only", None);

            cx.action(
                "fail the wide scan and distinguish missing HMS details from an empty prefix",
            );
            f.install(vec![
                table(AMOUNT, DAY, false),
                names(&[OLD, NEW]),
                details(
                    &[OLD, NEW],
                    &[
                        part("2026-01-01", "s3a://current/run-17", true),
                        part("2025-12-31", "s3a://archive/day", false),
                    ],
                ),
            ]);
            let error = reject("SELECT sum(amount) FROM shop.sales.items")?;
            ensure!(error["errorName"] == "NOT_SUPPORTED");
            record("requires ORC", Some(error));
            ensure!(
                f.observed()
                    .iter()
                    .any(|s| s == "details ds=2025-12-31,ds=2026-01-01")
            );
            f.install(vec![
                table(AMOUNT, DAY, false),
                names(&[NEW]),
                details(&[NEW], &[]),
            ]);
            let n = f.storage.request_count();
            let error = reject(TODAY)?;
            ensure!(
                error["errorName"] == "REMOTE_TASK_ERROR"
                    && error["message"]
                        .as_str()
                        .is_some_and(|text| text.contains("HIVE_PARTITION_DROPPED_DURING_QUERY"))
            );
            record("dropped partition", Some(error));
            ensure!(
                f.storage.request_count() == n
                    && f.observed().iter().any(|s| s == "details ds=2026-01-01")
            );
            narrow("s3a://current/empty");
            ensure!(query(&actor, TODAY)?.1.is_empty());
            record("empty prefix", None);

            cx.action("resolve moves from HMS and never normalize object keys");
            put("orders//new/part", &[200])?;
            put("orders/new/part", &[100])?;
            narrow("s3a://current/orders//new/");
            let start = f.storage.request_log().len();
            ensure!(query(&actor, TODAY)?.1 == [json!(["2026-01-01", 200])]);
            let log = f.storage.request_log();
            ensure!(
                log[start..]
                    .iter()
                    .any(|r| r.path == "/current/orders//new/part")
            );
            ensure!(
                !log[start..]
                    .iter()
                    .any(|r| r.path == "/current/orders/new/part")
            );
            record("double separator", None);
            narrow("s3a://current/orders/new/");
            ensure!(query(&actor, TODAY)?.1 == [json!(["2026-01-01", 100])]);
            record("single separator", None);
            narrow("s3a://current/run-17");
            f.storage
                .remove_before_get_for_test("current", "run-17/part")?;
            let error = reject(TODAY)?;
            ensure!(error["errorName"] == "REMOTE_TASK_ERROR");
            record("missing file", Some(error));
            ensure!(
                f.storage
                    .request_log()
                    .iter()
                    .any(|r| r.path == "/current/run-17/part" && r.status == 404)
            );

            cx.action("read two managed partitions with equal typed keys and distinct names");
            put("a/part", &[4])?;
            put("b/part", &[6])?;
            f.install(vec![
                table(AMOUNT, &[("p", "int")], true),
                names(&["p=007", "p=7", "p="]),
                details(
                    &["p=007", "p=7"],
                    &[
                        part("7", "s3://current/b", true),
                        part("007", "s3://current/a", true),
                    ],
                ),
            ]);
            ensure!(
                query(
                    &actor,
                    "SELECT p,count(*),sum(amount) FROM shop.sales.items WHERE p=7 GROUP BY p"
                )?
                .1 == [json!([7, 2, 10])]
            );
            record("equal integers", None);
            f.install(vec![
                table(AMOUNT, &[("p", "bigint")], true),
                names(&["p="]),
                details(&["p="], &[part("", "s3://current/a", true)]),
            ]);
            let error = reject("SELECT p FROM shop.sales.items")?;
            ensure!(error["errorName"] == "GENERIC_USER_ERROR");
            record("empty integer", Some(error));
            ensure!(f.observed().iter().any(|s| s == "details p="));
            let null = "__HIVE_DEFAULT_PARTITION__";
            let keys = ["p=__HIVE_DEFAULT_PARTITION__", "p=x%2Fy%3Dz%25雪"];
            f.install(vec![
                table(AMOUNT, &[("p", "string")], false),
                names(&keys),
                details(
                    &keys,
                    &[
                        part("x/y=z%雪", "s3://current/b", true),
                        part(null, "s3://current/a", true),
                    ],
                ),
            ]);
            ensure!(
                query(
                    &actor,
                    "SELECT p,amount FROM shop.sales.items ORDER BY amount"
                )?
                .1 == [json!([null, 4]), json!(["x/y=z%雪", 6])]
            );
            record("escaped keys", None);
            Ok(())
        })();
        fs::write(
            cx.scenario_root().join("partition-requests.json"),
            serde_json::to_vec_pretty(&json!({"checks":checks,"last_calls":f.observed()}))?,
        )?;
        result
    }
    fn teardown(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
}
