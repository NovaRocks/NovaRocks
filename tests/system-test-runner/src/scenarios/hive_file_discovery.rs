// SPDX-License-Identifier: Apache-2.0

//! The same physical files are addressed through a table, a partition and
//! a manifest with repeated references. SQL totals and the role-specific HTTP log are independent.
use super::{
    connector::require_three_backends,
    hive_scan_fixture::{
        Fixture, Format, READERS, Reply, declaration, details, names, partition_at, table, table_at,
    },
    show_metadata_type_signatures::query,
};
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    },
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::loopback_s3::{LoopbackS3Archive, LoopbackS3Object};
use serde_json::{Value, json};
use std::{fs, path::Path, sync::Mutex};

#[derive(Default)]
pub(super) struct HiveFileDiscovery(Mutex<Option<Fixture>>);
const DATA: &[(&str, &str)] = &[("amount", "bigint")];
const ROOT: &str = "s3://warehouse/_data";
const LINKS: &str = "s3a://links/sales";
const F: &str = "s3://warehouse/_data/f";
const G: &str = "s3://warehouse/_data/g";

fn unpartitioned(path: &str, format: Format) -> Vec<Reply> {
    vec![table_at(DATA, &[], false, None, path, format)]
}
fn linked() -> Vec<Reply> {
    unpartitioned(LINKS, Format::SymlinkParquet)
}

impl Scenario for HiveFileDiscovery {
    fn name(&self) -> &'static str {
        "connector/hive-file-discovery"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "object-storage",
            secondary: &["catalog.planning", "query.result"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (f, launch) = Fixture::start_with(root, |base| {
            [
                ("nested", "hive.s3-glacier-filter", "READ_ALL"),
                ("warm", "hive.s3-glacier-filter", "READ_NON_GLACIER"),
                (
                    "restored",
                    "hive.s3.storage-class-filter",
                    "READ_NON_GLACIER_AND_RESTORED",
                ),
            ]
            .into_iter()
            .map(|(name, key, mode)| {
                let mut c = base.clone();
                c.name = name.into();
                c.properties.extend([
                    ("hive.recursive-directories".into(), "true".into()),
                    ("hive.ignore-absent-partitions".into(), "true".into()),
                    (key.into(), mode.into()),
                ]);
                c
            })
            .collect()
        })?;
        *self.0.lock().unwrap() = Some(f);
        Ok(launch)
    }
    fn teardown(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        use LoopbackS3Archive::{DeepArchive, Glacier};
        require_three_backends(cx)?;
        let guard = self.0.lock().unwrap();
        let f = guard.as_ref().context("missing Hive discovery fixture")?;
        let actor = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &cx.scenario_root().join("reader"),
        )?;
        let put = |bucket: &str, key: &str, bytes: &[u8]| {
            f.storage.replace_object_for_test(LoopbackS3Object {
                bucket: bucket.into(),
                key: key.into(),
                bytes: bytes.to_vec(),
            })
        };
        let mut checks = Vec::new();
        let mut run = |sql: &str, replies: Vec<Reply>, expected: Option<Value>| -> Result<_> {
            f.install(replies);
            let mark = f.storage.request_log().len();
            let outcome = if let Some(expected) = expected {
                let rows = query(&actor, sql).with_context(|| sql.to_owned())?.1;
                ensure!(rows == [expected], "{sql}: {rows:?}");
                json!({"rows":rows})
            } else {
                let pages = actor.execute(sql)?;
                let last = pages.last().context("missing terminal page")?;
                let error = last.json()?["error"].clone();
                ensure!(
                    last.next_uri()?.is_none() && error.is_object(),
                    "{sql}: expected failure"
                );
                json!({"error":error})
            };
            let log = f.storage.request_log().split_off(mark);
            let trace=log.iter().map(|r|json!({"path":r.path,"status":r.status,"bytes":r.bytes_written,"role":r.credential_key_id})).collect::<Vec<_>>();
            checks.push(json!({"sql":sql,"hms":f.observed(),"outcome":outcome,"storage":trace}));
            Ok((log, outcome))
        };
        let result = (|| -> Result<()> {
            cx.action("apply recursion and S3 restore status below a hidden table root");
            for (path, n) in [
                ("f", 7),
                ("g", 11),
                ("a/h", 5),
                ("a/_skip/f", 101),
                ("_stage/i", 102),
                (".old", 103),
                ("a/.tmp", 104),
            ] {
                f.put_amounts_in("warehouse", &format!("_data/{path}"), &[n])?;
            }
            put("warehouse", "_data/zero", b"")?;
            f.storage
                .archive_for_test("warehouse", "_data/g", DeepArchive { restored: false })?;
            f.storage
                .archive_for_test("warehouse", "_data/a/h", Glacier { restored: true })?;
            for (catalog, total, count) in [
                ("shop", 18, 2),
                ("nested", 23, 3),
                ("warm", 7, 1),
                ("restored", 12, 2),
            ] {
                let sql = format!("SELECT sum(amount),count(*) FROM {catalog}.sales.items");
                let (log, _) = run(
                    &sql,
                    unpartitioned(ROOT, Format::Parquet),
                    Some(json!([total, count])),
                )?;
                for r in log
                    .iter()
                    .filter(|r| r.path.starts_with("/warehouse/_data/"))
                {
                    ensure!(matches!(
                        r.path.as_str(),
                        "/warehouse/_data/f" | "/warehouse/_data/g" | "/warehouse/_data/a/h"
                    ));
                    ensure!(
                        r.credential_key_id
                            .as_ref()
                            .is_some_and(|id| READERS[1..].contains(&id.as_str()))
                    );
                }
            }

            cx.action("preserve duplicate references and authorize a target bucket separately");
            let write = |s: &str| put("links", "sales/_nested/manifest", s.as_bytes());
            put("links", "sales/_temporary", b"broken")?;
            put("links", "sales/.crc", b"broken")?;
            write(&format!("{F}\r\n{F}\n{G}\ns3://warehouse/_data/zero\n"))?;
            let sum = "SELECT sum(amount) FROM shop.sales.items";
            let (log, _) = run(sum, linked(), Some(json!([25])))?;
            ensure!(
                log.iter()
                    .filter(|r| r.path.trim_end_matches('/') == "/warehouse")
                    .count()
                    == 1
            );
            ensure!(log.iter().any(|r| r.path == "/links/sales/_nested/manifest"
                && r.credential_key_id.as_deref() == Some(READERS[0])));
            ensure!(
                log.iter()
                    .all(|r| !r.path.contains("/a/h") && !r.path.ends_with("/zero"))
            );

            let partition = vec![
                table(DATA, &[("p", "string")], false),
                names(&["p=one"]),
                details(
                    &["p=one"],
                    &[partition_at("one", LINKS, DATA, Format::SymlinkParquet)],
                ),
            ];
            run(
                "SELECT p,sum(amount) FROM shop.sales.items GROUP BY p",
                partition,
                Some(json!(["one", 25])),
            )?;

            cx.action("filter the referenced target but never filter the manifest itself");
            let warm = "SELECT sum(amount) FROM warm.sales.items";
            let (log, err) = run(warm, linked(), None)?;
            ensure!(err["error"]["errorName"] == "REMOTE_TASK_ERROR", "{err}");
            ensure!(log.iter().all(|r| !r.path.ends_with("/g")));
            write(&format!("{F}\n{F}"))?;
            f.storage.archive_for_test(
                "links",
                "sales/_nested/manifest",
                Glacier { restored: false },
            )?;
            run(warm, linked(), Some(json!([14])))?;

            cx.action("read exactly the manifest paths across repeated separators and buckets");
            f.put_amounts_in("other", "orders//new/f", &[200])?;
            f.put_amounts_in("other", "orders/new/f", &[100])?;
            f.put_amounts_in("other", "orders//new/extra", &[999])?;
            write(&format!(
                "s3://other/orders//new/f\n{F}\ns3://other/orders/new/f\ns3://other/orders//new/f"
            ))?;
            let (log, _) = run(sum, linked(), Some(json!([507])))?;
            ensure!(log.iter().all(|r| !r.path.ends_with("/extra")));

            cx.action("distinguish an unknown prefix from an unreadable manifest target");
            for (session, calls) in [
                ("", 2),
                ("WITH SESSION shop.ignore_absent_partitions=true ", 1),
            ] {
                let sql = format!("{session}SELECT count(*) FROM shop.sales.items");
                let (log, _) = run(
                    &sql,
                    unpartitioned("s3://empty/p", Format::Parquet),
                    Some(json!([0])),
                )?;
                ensure!(log.len() == calls, "{sql}: {log:?}");
            }
            let (log, err) = run(sum, unpartitioned(LINKS, Format::SymlinkOrc), None)?;
            ensure!(
                log.is_empty() && err["error"]["errorName"] == "NOT_SUPPORTED",
                "{err}"
            );
            for body in [
                "s3://warehouse/_data/missing",
                "s3://warehouse/_data/.old",
                "s3://warehouse/_data/zero\n\n",
                "s3://other/orders/../f",
            ] {
                write(body)?;
                let (log, _) = run(warm, linked(), None)?;
                ensure!(log.iter().all(|r| r.path.starts_with("/links")
                    || r.path.trim_end_matches('/') == "/warehouse"));
            }
            f.storage.deny_bucket_for_test("denied");
            write("s3://denied/_data/f")?;
            let (log, _) = run(warm, linked(), None)?;
            ensure!(
                log.iter()
                    .any(|r| r.status == 403 && r.path.trim_end_matches('/') == "/denied")
            );
            ensure!(log.iter().all(|r| !r.path.starts_with("/warehouse")));

            cx.action("keep file loss and corrupt Parquet as query failures after listing");
            write(F)?;
            f.storage
                .remove_before_get_for_test("warehouse", "_data/f")?;
            let (log, _) = run(warm, linked(), None)?;
            ensure!(
                log.iter()
                    .any(|r| r.status == 404 && r.path.ends_with("/f"))
            );
            put("warehouse", "_data/f", b"not a Parquet file")?;
            let (log, _) = run(warm, linked(), None)?;
            ensure!(
                log.iter()
                    .any(|r| r.path.ends_with("/f") && r.bytes_written > 0)
            );
            Ok(())
        })();
        fs::write(
            cx.scenario_root().join("file-discovery.json"),
            serde_json::to_vec_pretty(&checks)?,
        )?;
        result
    }
}
