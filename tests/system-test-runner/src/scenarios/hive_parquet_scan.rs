// SPDX-License-Identifier: Apache-2.0

//! A single ordinary table served over binary HMS. All objects and identities
//! are private to this invocation. No external services or prepared inputs.
use super::{
    connector::{ACCEPTANCE_WORKERS, require_three_backends},
    mv_uea7::install_role_local_catalogs,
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
use novarocks_cluster_harness::{
    loopback_s3::{LoopbackS3Config, LoopbackS3Fixture, LoopbackS3Object},
    preconfigured_catalog::RoleCatalogFixture,
};
use parquet::arrow::ArrowWriter;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    sync::{Arc, Mutex},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    runtime::Runtime,
};

const READERS: [&str; 4] = ["list", "read-a", "read-b", "read-c"];
const COUNT: &str = "SELECT count(*) FROM shop.sales.items";

#[derive(Default)]
pub(super) struct HiveParquetScan(Mutex<Option<(Runtime, LoopbackS3Fixture)>>);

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
        ScenarioDeclaration::member(file!()).with_workers(ACCEPTANCE_WORKERS)
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (runtime, uri) = metastore()?;
        let storage = LoopbackS3Fixture::start(LoopbackS3Config::for_access_key(READERS[0]))?;
        storage.allow_test_principals(&READERS);
        let catalog = RoleCatalogFixture {
            name: "shop".into(),
            trino_compatible: true,
            extension: None,
            properties: BTreeMap::from([
                ("connector.name".into(), "hive".into()),
                ("hive.metastore.uri".into(), uri),
                ("hive.metastore.username".into(), "warehouse_reader".into()),
                ("hive.metastore.thrift.catalog-name".into(), "east".into()),
                ("fs.s3.enabled".into(), "true".into()),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.endpoint".into(), storage.endpoint().into()),
                ("s3.path-style-access".into(), "true".into()),
                ("s3.aws-access-key".into(), "${ENV:HIVE_ACCESS}".into()),
                ("s3.aws-secret-key".into(), "${ENV:HIVE_SECRET}".into()),
            ]),
        };
        let mut launch = ScenarioLaunchConfig::default();
        install_role_local_catalogs(root, &mut launch, &[catalog])?;
        let env = &mut launch.child_environment;
        env.fe.insert("HIVE_ACCESS".into(), READERS[0].into());
        for role in [&mut env.fe, &mut env.be] {
            role.insert("HIVE_SECRET".into(), "fixture-secret".into());
        }
        for (index, reader) in READERS[1..].iter().enumerate() {
            env.be_by_index
                .entry(index)
                .or_default()
                .insert("HIVE_ACCESS".into(), (*reader).into());
        }
        *self.0.lock().unwrap() = Some((runtime, storage));
        Ok(launch)
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let fixtures = self.0.lock().unwrap();
        let (_, storage) = fixtures.as_ref().context("missing Hive scan fixture")?;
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

fn metastore() -> Result<(Runtime, String)> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let peer = runtime.block_on(TcpListener::bind("127.0.0.1:0"))?;
    let uri = format!("thrift://{}", peer.local_addr()?);
    runtime.spawn(async move {
        while let Ok((mut socket, _)) = peer.accept().await {
            tokio::spawn(async move {
                for (call, reply) in exchange() {
                    let mut bytes = vec![0; call.len()];
                    if socket.read_exact(&mut bytes).await.is_err()
                        || bytes != call
                        || socket.write_all(&reply).await.is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    Ok((runtime, uri))
}

// HMS binary protocol, one connection per operation. Independent of the
// generated client. Serve only the two calls for this named table.
fn exchange() -> [(Vec<u8>, Vec<u8>); 2] {
    fn text(s: &str) -> Vec<u8> {
        [(s.len() as i32).to_be_bytes().as_slice(), s.as_bytes()].concat()
    }
    fn field(id: u8, s: &str) -> Vec<u8> {
        [vec![11, 0, id], text(s)].concat()
    }
    fn header(method: &str, kind: u8, seq: u8) -> Vec<u8> {
        [vec![128, 1, 0, kind], text(method), vec![0, 0, 0, seq]].concat()
    }
    let init = [
        header("set_ugi", 1, 1),
        field(1, "warehouse_reader"),
        vec![15, 0, 2, 11, 0, 0, 0, 0, 0],
    ]
    .concat();
    let groups = [header("set_ugi", 2, 1), vec![15, 0, 0, 11, 0, 0, 0, 0, 0]].concat();
    let call = [
        header("get_table_req", 1, 2),
        vec![12, 0, 1],
        field(1, "sales"),
        field(2, "items"),
        vec![12, 0, 3, 15, 0, 1, 8, 0, 0, 0, 1, 0, 0, 0, 2, 0],
        field(4, "east"),
        vec![0, 0],
    ]
    .concat();
    let reply = [
        header("get_table_req", 2, 2),
        vec![12, 0, 0, 12, 0, 1],
        field(1, "items"),
        field(2, "sales"),
        vec![12, 0, 7, 15, 0, 1, 12, 0, 0, 0, 2],
        field(1, "amount"),
        field(2, "bigint"),
        vec![0],
        field(1, "note"),
        field(2, "string"),
        vec![0],
        field(2, "s3://warehouse/sales"),
        field(
            3,
            "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
        ),
        vec![12, 0, 7],
        field(
            2,
            "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
        ),
        vec![0, 0],
        vec![15, 0, 8, 12, 0, 0, 0, 0],
        field(12, "EXTERNAL_TABLE"),
        field(17, "east"),
        vec![0, 0, 0],
    ]
    .concat();
    [(init, groups), (call, reply)]
}
