// SPDX-License-Identifier: Apache-2.0

//! Read an independently authored Iceberg v2 table through the metastore.
//! The two snapshots have fixed identities. Only the HMS pointer advances.
use super::{
    connector::require_three_backends,
    hive_scan_fixture::{
        Fixture, READERS, Reply, declaration, field, header, list, strings, table, text,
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
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use novarocks_cluster_harness::{
    loopback_s3::{LoopbackS3Fixture, LoopbackS3Object},
    preconfigured_catalog::RoleCatalogFixture,
};
use novarocks_iceberg::iceberg::{
    io::FileIO,
    spec::{
        DataContentType, DataFileBuilder, DataFileFormat, ManifestListWriter,
        ManifestWriterBuilder, PartitionSpec, Schema, Struct,
    },
};
use parquet::arrow::ArrowWriter;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    path::Path,
    sync::{Arc, Mutex},
};
const UUID: &str = "730dfb27-5521-43c3-9d4f-d33fb350eff2";
const ROOT: &str = "s3://warehouse/refunds";
const CURRENT: &str = "SELECT sum(amount) FROM accounting.sales.refunds";

fn put(store: &LoopbackS3Fixture, key: &str, bytes: Vec<u8>) -> Result<()> {
    store.replace_object_for_test(LoopbackS3Object {
        bucket: "warehouse".into(),
        key: key.into(),
        bytes,
    })
}

async fn snapshots(
    store: &LoopbackS3Fixture,
    dir: &Path,
    prefix: &str,
    uuid: &str,
    amounts: &[i64],
) -> Result<()> {
    let root = dir.join(prefix);
    fs::create_dir(&root)?;
    let location = format!("s3://warehouse/{prefix}");
    let io = FileIO::new_with_fs();
    let schema = json!({"type":"struct","schema-id":0,"fields":[{"id":1,"name":"amount","required":false,"type":"long"}]});
    let physical = Arc::new(ArrowSchema::new(vec![
        Field::new("amount", DataType::Int64, true)
            .with_metadata(HashMap::from([("PARQUET:field_id".into(), "1".into())])),
    ]));
    let schema_ref = Arc::new(serde_json::from_value::<Schema>(schema.clone())?);
    let mut metadata = json!({
     "format-version":2,"table-uuid":uuid,"location":location,
     "last-column-id":1,"schemas":[schema],"current-schema-id":0,
     "partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,"last-partition-id":999,
     "properties":{},"snapshots":[],"snapshot-log":[],"metadata-log":[],
     "sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0
    });
    let mut manifests = vec![];
    for (index, &amount) in amounts.iter().enumerate() {
        let seq = (index + 1) as i64;
        let id = 100 + seq;
        let ts = 1740000000000_i64 + seq * 1000;
        let data = format!("part{seq}.parquet");
        let mut writer = ArrowWriter::try_new(Vec::new(), physical.clone(), None)?;
        writer.write(&RecordBatch::try_new(
            physical.clone(),
            vec![Arc::new(Int64Array::from(vec![amount]))],
        )?)?;
        let bytes = writer.into_inner()?;
        let file = DataFileBuilder::default()
            .file_path(format!("{location}/{data}"))
            .file_format(DataFileFormat::Parquet)
            .file_size_in_bytes(bytes.len() as u64)
            .record_count(1)
            .partition(Struct::empty())
            .content(DataContentType::Data)
            .build()?;
        put(store, &format!("{prefix}/{data}"), bytes)?;
        let m = format!("manifest{seq}.avro");
        let path = |key: &str| format!("file://{}", root.join(key).display());
        let mut writer = ManifestWriterBuilder::new(
            io.new_output(path(&m))?,
            Some(id),
            schema_ref.clone(),
            PartitionSpec::unpartition_spec(),
        )
        .build_v2_data();
        writer.add_file(file, seq)?;
        let mut manifest = writer.write_manifest_file().await?;
        put(store, &format!("{prefix}/{m}"), fs::read(root.join(&m))?)?;
        manifest.manifest_path = format!("{location}/{m}");
        manifest.sequence_number = seq;
        manifest.min_sequence_number = seq;
        manifests.push(manifest);
        let list_key = format!("list{seq}.avro");
        let parent = (seq == 2).then_some(101_i64);
        let mut list = ManifestListWriter::v2(
            io.new_output(path(&list_key))?.writer().await?,
            id,
            parent,
            seq,
        );
        list.add_manifests(manifests.iter().cloned())?;
        list.close().await?;
        put(
            store,
            &format!("{prefix}/{list_key}"),
            fs::read(root.join(&list_key))?,
        )?;
        let mut snapshot = json!({"snapshot-id":id,"timestamp-ms":ts,"sequence-number":seq,"schema-id":0,
     "manifest-list":format!("{location}/{list_key}"),"summary":{"operation":"append","total-records":seq.to_string()}});
        if let Some(parent) = parent {
            snapshot["parent-snapshot-id"] = json!(parent);
        }
        metadata["last-updated-ms"] = json!(ts);
        metadata["last-sequence-number"] = json!(seq);
        metadata["current-snapshot-id"] = json!(id);
        metadata["refs"] = json!({"main":{"snapshot-id":id,"type":"branch"},"first":{"snapshot-id":101,"type":"tag"}});
        metadata["snapshots"]
            .as_array_mut()
            .context("snapshots")?
            .push(snapshot);
        metadata["snapshot-log"]
            .as_array_mut()
            .context("log")?
            .push(json!({"timestamp-ms":ts,"snapshot-id":id}));
        put(
            store,
            &format!("{prefix}/v{seq}.metadata.json"),
            serde_json::to_vec(&metadata)?,
        )?;
    }
    Ok(())
}

const DEFAULT: &str = "accounting_reader";
const NAMED: &str = "regional_reader";
enum Entry<'a> {
    Iceberg(Option<&'a str>),
    Foreign,
    Absent,
}

fn lookup(user: &'static str, name: &str, entry: Entry<'_>) -> Reply {
    let named = user == NAMED;
    let method = "get_table_req";
    let catalog = if named { field(4, "east") } else { vec![] };
    let request = [
        header(method, 1, 2),
        vec![12, 0, 1],
        field(1, "sales"),
        field(2, name),
        vec![12, 0, 3, 15, 0, 1, 8, 0, 0, 0, 1, 0, 0, 0, 2, 0],
        catalog,
        vec![0, 0],
    ]
    .concat();
    let mut answer = header(method, 2, 2);
    if matches!(entry, Entry::Absent) {
        answer.extend([12, 0, 2]);
        answer.extend(field(1, "absent"));
        answer.extend([0, 0]);
    } else {
        answer.extend([12, 0, 0, 12, 0, 1]);
        answer.extend(field(1, name));
        answer.extend(field(2, "sales"));
        if let Entry::Iceberg(path) = entry {
            answer.extend([
                13,
                0,
                9,
                11,
                11,
                0,
                0,
                0,
                if path.is_some() { 2 } else { 1 },
            ]);
            answer.extend(text("table_type"));
            answer.extend(text(if named { "iceberg" } else { "ICEBERG" }));
            if let Some(path) = path {
                answer.extend(text("metadata_location"));
                answer.extend(text(path));
            }
        }
        answer.extend(field(12, "EXTERNAL_TABLE"));
        if named {
            answer.extend(field(17, "east"));
        }
        answer.extend([0, 0, 0]);
    }
    Reply {
        tag: user.into(),
        user,
        request,
        answer,
    }
}

fn database(user: &'static str, db: &str) -> Reply {
    let method = "get_database";
    let catalog = if user == NAMED {
        field(8, "east")
    } else {
        vec![]
    };
    Reply {
        user,
        tag: "database".into(),
        request: [header(method, 1, 2), field(1, db), vec![0]].concat(),
        answer: [
            header(method, 2, 2),
            vec![12, 0, 0],
            field(1, "sales"),
            catalog,
            vec![0, 0],
        ]
        .concat(),
    }
}

fn filtered(user: &'static str, db: &str) -> Reply {
    let method = "get_table_names_by_filter";
    let predicate = r#"hive_filter_field_params__table_type = "iceberg" or hive_filter_field_params__table_type = "ICEBERG""#;
    Reply {
        user,
        tag: format!("native {db}"),
        request: [
            header(method, 1, 2),
            field(1, db),
            field(2, predicate),
            vec![6, 0, 3, 255, 255, 0],
        ]
        .concat(),
        answer: [header(method, 2, 2), strings(0, &["refunds"]), vec![0]].concat(),
    }
}

fn inventory() -> Reply {
    let method = "get_table_meta";
    let summary = |name: &str| {
        [
            field(1, "sales"),
            field(2, name),
            field(3, "EXTERNAL_TABLE"),
            vec![0],
        ]
        .concat()
    };
    Reply {
        user: DEFAULT,
        tag: "inventory".into(),
        request: [
            header(method, 1, 2),
            field(1, "sales"),
            field(2, "*"),
            strings(3, &[]),
            vec![0],
        ]
        .concat(),
        answer: [
            header(method, 2, 2),
            list(0, 12, &[summary("items"), summary("refunds")]),
            vec![0],
        ]
        .concat(),
    }
}
#[derive(Default)]
pub(super) struct IcebergHms(Mutex<Option<Fixture>>);
impl Scenario for IcebergHms {
    fn name(&self) -> &'static str {
        "connector/hive-iceberg-hms-cutover"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.interop")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = Fixture::start_with(root, |hive| {
            let installed = |name: &str, user: &str, named: bool| {
                let mut catalog: RoleCatalogFixture = hive.clone();
                catalog.name = name.into();
                let p = &mut catalog.properties;
                p.insert("connector.name".into(), "iceberg".into());
                p.insert("iceberg.catalog.type".into(), "hive_metastore".into());
                p.insert("hive.metastore.username".into(), user.into());
                if !named {
                    p.remove("hive.metastore.thrift.catalog-name");
                }
                catalog.extension = Some(BTreeMap::from([(
                    "hms.warehouse".into(),
                    "s3://warehouse".into(),
                )]));
                catalog
            };
            vec![
                installed("accounting", DEFAULT, false),
                installed("regional", NAMED, true),
            ]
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
        let actor = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &cx.scenario_root().join("reader"),
        )?;
        let lock = self.0.lock().unwrap();
        let f = lock.as_ref().context("missing Iceberg fixture")?;
        let dir = cx.scenario_root().canonicalize()?;
        f.runtime
            .block_on(snapshots(&f.storage, &dir, "refunds", UUID, &[2, 5]))?;
        f.runtime.block_on(snapshots(
            &f.storage,
            &dir,
            "regional",
            "fa34427a-4168-42bf-8048-7b4c8da0e971",
            &[20],
        ))?;
        let publish = |state: Entry<'_>| {
            f.install(vec![
                lookup(DEFAULT, "refunds", state),
                database(DEFAULT, "sales"),
                database(NAMED, "@east#sales"),
                filtered(DEFAULT, "sales"),
                filtered(NAMED, "@east#sales"),
                Reply {
                    user: DEFAULT,
                    tag: "databases".into(),
                    request: [header("get_all_databases", 1, 2), vec![0]].concat(),
                    answer: [
                        header("get_all_databases", 2, 2),
                        strings(0, &["sales"]),
                        vec![0],
                    ]
                    .concat(),
                },
                lookup(
                    NAMED,
                    "refunds",
                    Entry::Iceberg(Some("s3://warehouse/regional/v1.metadata.json")),
                ),
                table(&[("amount", "bigint")], &[], false),
                inventory(),
            ])
        };
        let set = |seq: i64| {
            publish(Entry::Iceberg(Some(&format!(
                "{ROOT}/v{seq}.metadata.json"
            ))))
        };
        let sum = |sql: &str, expected: i64| -> Result<()> {
            let rows = query(&actor, sql)?.1;
            ensure!(
                rows == [json!([expected])],
                "expected {expected}, got {rows:?}"
            );
            Ok(())
        };
        cx.action(
            "read the fixed snapshot, advance the HMS pointer and reopen the historical version",
        );
        set(1);
        sum(CURRENT, 2)?;
        set(2);
        sum(CURRENT, 7)?;
        sum(
            "SELECT sum(amount) FROM accounting.sales.refunds FOR VERSION AS OF 101",
            2,
        )?;
        sum(
            "SELECT sum(amount) FROM accounting.sales.refunds FOR VERSION AS OF 'first'",
            2,
        )?;
        let files = f.storage.request_log();
        fs::write(
            dir.join("direct.json"),
            serde_json::to_vec_pretty(&json!({"uuid":UUID,"snapshots":[101,102],"sums":[2,7,2,2],
    "requests":files.iter().map(|r|json!([r.method,r.path,r.status])).collect::<Vec<_>>()}))?,
        )?;
        cx.action("check distinct catalog identities, the mixed inventory and the original metadata pointer");
        sum("SELECT sum(amount) FROM regional.sales.refunds", 20)?;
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
        sum("SELECT sum(amount) FROM shop.sales.items", 2)?;
        sum(CURRENT, 7)?;
        sum(
            "SELECT count(*) FROM accounting.sales.\"refunds$snapshots\"",
            2,
        )?;
        sum(
            "SELECT count(*) FROM accounting.information_schema.tables WHERE table_schema='sales' AND table_name IN ('items','refunds')",
            2,
        )?;
        let previous = f.observed().len();
        for catalog in ["accounting", "regional"] {
            let members = query(
                &actor,
                &format!("SELECT table_name FROM {catalog}.system.iceberg_tables WHERE table_schema='sales'"),
            )?.1;
            ensure!(
                members == [json!(["refunds"])],
                "incorrect native table listing {members:?}"
            );
        }
        let calls = f.observed();
        ensure!(
            calls[previous..].iter().all(|s| s != DEFAULT && s != NAMED),
            "materialized table details during native listing: {calls:?}"
        );
        for method in [
            DEFAULT,
            NAMED,
            "table",
            "inventory",
            "native sales",
            "native @east#sales",
        ] {
            ensure!(
                calls.iter().any(|s| s == method),
                "missing {method} in {calls:?}"
            );
        }
        let reject = |sql: &str| -> Result<Value> {
            let pages = actor.execute(sql)?;
            let terminal = pages.last().context("missing response")?;
            let error = terminal.json()?["error"].clone();
            ensure!(
                terminal.next_uri()?.is_none() && error.is_object(),
                "expected failure for {sql}"
            );
            Ok(error)
        };
        cx.action(
            "separate missing entries, foreign types and broken pointers before reading storage",
        );
        let mut failures = vec![];
        for (name, entry, expected) in [
            ("missing", Entry::Absent, "TABLE_NOT_FOUND"),
            ("foreign", Entry::Foreign, "NOT_SUPPORTED"),
            (
                "missing pointer",
                Entry::Iceberg(None),
                "GENERIC_USER_ERROR",
            ),
        ] {
            let absent = matches!(entry, Entry::Absent);
            publish(entry);
            let before = f.storage.request_count();
            let error = reject(CURRENT)?;
            let observed = f.observed();
            ensure!(
                error["errorName"] == expected,
                "wrong {name} failure {error}"
            );
            ensure!(
                before == f.storage.request_count()
                    && (observed == [DEFAULT] || (absent && observed == [DEFAULT, "database"])),
                "unexpected reads for {name}: {observed:?}"
            );
            failures.push(json!([name, error]));
        }
        put(&f.storage, "refunds/broken.metadata.json", b"{".to_vec())?;
        for (file, status) in [("broken", 200), ("absent", 404), ("denied", 403)] {
            if status == 403 {
                f.storage.allow_test_principals(&READERS[1..]);
            }
            publish(Entry::Iceberg(Some(&format!(
                "{ROOT}/{file}.metadata.json"
            ))));
            let before = f.storage.request_log().len();
            let error = reject(CURRENT)?;
            let expected = if status == 403 {
                "REMOTE_TASK_ERROR"
            } else {
                "GENERIC_USER_ERROR"
            };
            ensure!(
                error["errorName"] == expected,
                "wrong {file} failure {error}"
            );
            let requests = f.storage.request_log();
            ensure!(
                f.observed() == [DEFAULT] && requests[before..].iter().any(|r| r.status == status),
                "missing {status} during {file}"
            );
            failures.push(json!([file, error]));
        }
        f.storage.allow_test_principals(&READERS);
        set(2);
        let before = f.storage.object_snapshot_for_test();
        let error = reject("INSERT INTO accounting.sales.refunds VALUES 99")?;
        ensure!(
            error["message"].as_str().is_some_and(|message| message
                .contains("Hive Metastore catalog is a read-only compatibility entry")),
            "unexpected write failure {error}"
        );
        ensure!(before == f.storage.object_snapshot_for_test());
        failures.push(json!(["write", error]));
        sum(CURRENT, 7)?;
        fs::write(
            dir.join("observations.json"),
            serde_json::to_vec_pretty(&json!({"calls":calls,"failures":failures}))?,
        )?;
        Ok(())
    }
}
