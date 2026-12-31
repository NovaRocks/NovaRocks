// SPDX-License-Identifier: Apache-2.0

//! A single ordinary table served over binary HMS. All objects and identities
//! are private to this invocation. No external services or prepared inputs.
use super::{
    connector::require_three_backends,
    hive_scan_fixture::{Fixture, READERS, declaration, table},
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use novarocks_cluster_harness::loopback_s3::LoopbackS3Object;
use parquet::arrow::ArrowWriter;
use serde_json::json;
use std::{
    collections::BTreeSet,
    fs,
    path::Path,
    sync::{Arc, Mutex},
};
const COUNT: &str = "SELECT count(*) FROM shop.sales.items";

#[derive(Default)]
pub(super) struct HiveParquetScan(Mutex<Option<Fixture>>);

impl Scenario for HiveParquetScan {
    fn name(&self) -> &'static str {
        "connector/hive-parquet-scan"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "catalog.planning",
            secondary: &["object-storage", "scan.parallelism"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = Fixture::start(root)?;
        fixture.install(vec![table(
            &[("amount", "bigint"), ("note", "string")],
            &[],
            false,
        )]);
        *self.0.lock().unwrap() = Some(fixture);
        Ok(launch)
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let fixtures = self.0.lock().unwrap();
        let storage = &fixtures
            .as_ref()
            .context("missing Hive scan fixture")?
            .storage;
        let actor = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &cx.scenario_root().join("reader"),
        )?;
        let put = |name: &str, bytes: &[u8]| {
            storage.replace_object_for_test(LoopbackS3Object {
                bucket: "warehouse".into(),
                key: format!("sales/{name}"),
                bytes: bytes.to_vec(),
            })
        };
        let good = orders()?;
        let count = |n: i64| -> Result<()> {
            let rows = query(&actor, COUNT)?.1;
            ensure!(rows == [json!([n])], "unexpected row count: {rows:?}");
            Ok(())
        };
        let reject = || -> Result<()> {
            let pages = actor.execute(COUNT)?;
            let last = pages.last().context("missing terminal page")?;
            ensure!(
                last.next_uri()?.is_none() && last.json()?["error"].is_object(),
                "unexpected successful or unfinished scan"
            );
            Ok(())
        };
        let run =
            (|| -> Result<()> {
                cx.action("exclude hidden, empty and nested files before opening any data");
                for key in ["_SUCCESS", ".tmp", "nested/copy"] {
                    put(key, &good)?;
                }
                put("empty", &[])?;
                count(0)?;
                put("part", &good)?;
                count(3)?;
                ensure!(
                    query(
                        &actor,
                        "SELECT note,amount,amount FROM shop.sales.items ORDER BY amount"
                    )?
                    .1 == [
                        json!([null, 3, 3]),
                        json!([null, 3, 3]),
                        json!(["NULL", 8, 8])
                    ]
                );
                ensure!(
                    query(
                        &actor,
                        "SELECT amount FROM shop.sales.items WHERE note IS NULL"
                    )?
                    .1 == [json!([3]), json!([3])]
                );
                ensure!(
                    query(
                        &actor,
                        "SELECT count(note),sum(amount) FROM shop.sales.items"
                    )?
                    .1 == [json!([1, 14])]
                );
                let requests = storage.request_log();
                ensure!(
                    requests
                        .iter()
                        .any(|r| r.path.ends_with("/sales/part") && r.bytes_written > 0)
                );
                ensure!(requests.iter().any(|r| r.credential_key_id.as_deref()
                    == Some(READERS[0])
                    && r.method == "GET"));
                for r in requests {
                    let key = r.credential_key_id.context("missing role identity")?;
                    if r.path.contains("/sales/") {
                        ensure!(
                            r.path.ends_with("/sales/part") && READERS[1..].contains(&key.as_str()),
                            "unexpected object request {}",
                            r.path
                        );
                    } else {
                        ensure!(key == READERS[0], "unexpected worker listing");
                    }
                }
                cx.action("fail on a visible corrupt file and recover on an independent statement");
                put("broken", b"not parquet")?;
                reject()?;
                ensure!(
                    storage
                        .request_log()
                        .iter()
                        .any(|r| r.path.ends_with("/sales/broken") && r.bytes_written > 0)
                );
                storage.remove_object_for_test("warehouse", "sales/broken")?;
                count(3)?;
                cx.action("deny coordinator enumeration before delivery to any worker");
                let before = storage.request_log().len();
                storage.allow_test_principals(&READERS[1..]);
                reject()?;
                let denied = storage.request_log();
                ensure!(
                    denied.len() > before
                        && denied[before..]
                            .iter()
                            .all(|r| r.status == 403 && !r.path.contains("/sales/"))
                );
                storage.allow_test_principals(&READERS);
                cx.action("observe file GETs under distinct worker-local identities in one scan");
                for i in 1..24 {
                    put(&format!("part-{i}"), &good)?;
                }
                let before = storage.request_log().len();
                count(72)?;
                let log = storage.request_log();
                let reads: Vec<_> = log[before..]
                    .iter()
                    .filter(|r| {
                        r.method == "GET" && r.path.contains("/sales/part") && r.bytes_written > 0
                    })
                    .collect();
                let keys: BTreeSet<_> = reads
                    .iter()
                    .filter_map(|r| r.credential_key_id.as_deref())
                    .collect();
                ensure!(
                    keys.len() > 1 && keys.iter().all(|k| READERS[1..].contains(k)),
                    "unexpected worker evidence {keys:?}"
                );
                ensure!(reads.iter().map(|r| &r.path).collect::<BTreeSet<_>>().len() == 24);
                Ok(())
            })();
        fs::write(cx.scenario_root().join("hive-object-requests.json"),serde_json::to_vec_pretty(
            &storage.request_log().iter().map(|r|json!({"path":r.path,"method":r.method,"principal":r.credential_key_id,"status":r.status,"bytes":r.bytes_written})).collect::<Vec<_>>())?)?;
        run
    }
    fn teardown(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
}

fn orders() -> Result<Vec<u8>> {
    // File roots are deliberately reversed relative to the metastore.
    let rows = RecordBatch::try_from_iter([
        (
            "note",
            Arc::new(StringArray::from(vec![None, None, Some("NULL")])) as ArrayRef,
        ),
        (
            "amount",
            Arc::new(Int64Array::from(vec![3, 3, 8])) as ArrayRef,
        ),
    ])?;
    let mut w = ArrowWriter::try_new(Vec::new(), rows.schema(), None)?;
    w.write(&rows)?;
    Ok(w.into_inner()?)
}
