// SPDX-License-Identifier: Apache-2.0

//! Compare server results and worker GET ranges against independently
//! written Dremel levels and the original Parquet column chunk extents.
use super::{
    connector::require_three_backends,
    hive_scan_fixture::{
        Fixture, Format, READERS, Reply, declaration, details, names, partition_at, table_at,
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
use novarocks_cluster_harness::loopback_s3::LoopbackS3Object;
use parquet::{
    data_type::{ByteArray, ByteArrayType, Int32Type, Int96, Int96Type},
    file::writer::SerializedFileWriter,
    schema::parser::parse_message_type,
};
use serde_json::{Value, json};
use std::{
    fs,
    ops::Range,
    path::Path,
    sync::{Arc, Mutex},
};

const ROW: &str = "struct<id:bigint,city:string>";
const WIDE: &str = "struct<city:string,id:bigint,allowed:int>";

fn writer(schema: &str) -> Result<SerializedFileWriter<Vec<u8>>> {
    Ok(SerializedFileWriter::new(
        Vec::new(),
        Arc::new(parse_message_type(schema)?),
        Default::default(),
    )?)
}

fn customer(definitions: &[i16], values: &[i32]) -> Result<Vec<u8>> {
    let mut f = writer("message orders {optional group customer {optional int32 ID;}}")?;
    let mut group = f.next_row_group()?;
    let mut c = group.next_column()?.context("customer.id")?;
    c.typed::<Int32Type>()
        .write_batch(values, Some(definitions), None)?;
    c.close()?;
    group.close()?;
    Ok(f.into_inner()?)
}

fn siblings() -> Result<(Vec<u8>, Vec<Range<usize>>)> {
    let mut f=writer("message orders {required group customer {
        required int32 ID; required int32 allowed; required binary city (UTF8); required binary obsolete;
    }}")?;
    let mut group = f.next_row_group()?;
    for values in [[7, 8], [1, 0]] {
        let mut c = group.next_column()?.context("customer integer")?;
        c.typed::<Int32Type>().write_batch(&values, None, None)?;
        c.close()?;
    }
    // Keep the three observed leaves outside the footer probe. Physical
    // order also places the two fields used by the policy next to each other.
    for values in [
        [ByteArray::from("Paris"), ByteArray::from("Seoul")],
        [
            ByteArray::from(vec![42; 4 * 1024 * 1024]),
            ByteArray::from("old"),
        ],
    ] {
        let mut c = group.next_column()?.context("customer text")?;
        c.typed::<ByteArrayType>()
            .write_batch(&values, None, None)?;
        c.close()?;
    }
    let meta = group.close()?;
    let ranges = meta
        .columns()
        .iter()
        .take(3)
        .map(|col| {
            let (start, len) = col.byte_range();
            start as usize..(start + len) as usize
        })
        .collect();
    Ok((f.into_inner()?, ranges))
}

fn collections() -> Result<Vec<u8>> {
    let mut f=writer("message t {required int32 seq;
        optional group event {optional group times (LIST) {repeated group list {optional int96 element;}}}
        optional group attrs (MAP) {repeated group key_value {required int32 key; optional int32 value;}}
    }")?;
    let mut group = f.next_row_group()?;
    let mut seq = group.next_column()?.context("seq")?;
    seq.typed::<Int32Type>()
        .write_batch(&[1, 2, 3, 4], None, None)?;
    seq.close()?;
    let mut far = Int96::new();
    far.set_data(123_456_789, 0, 2_634_167);
    let mut epoch = Int96::new();
    epoch.set_data(0, 0, 2_440_588);
    let mut times = group.next_column()?.context("event.times")?;
    // Parent null, list null, empty list, [2500, null, 1970].
    times.typed::<Int96Type>().write_batch(
        &[far, epoch],
        Some(&[0, 1, 2, 4, 3, 4]),
        Some(&[0, 0, 0, 0, 1, 1]),
    )?;
    times.close()?;
    // NULL, {}, {1: NULL}, {1: 11, 2: 22}.
    let mut key = group.next_column()?.context("map key")?;
    key.typed::<Int32Type>().write_batch(
        &[1, 1, 2],
        Some(&[0, 1, 2, 2, 2]),
        Some(&[0, 0, 0, 0, 1]),
    )?;
    key.close()?;
    let mut value = group.next_column()?.context("map value")?;
    value.typed::<Int32Type>().write_batch(
        &[11, 22],
        Some(&[0, 1, 2, 3, 3]),
        Some(&[0, 0, 0, 0, 1]),
    )?;
    value.close()?;
    group.close()?;
    Ok(f.into_inner()?)
}

fn prior(from: &str, to: &str, directory: &str) -> Vec<Reply> {
    vec![
        table_at(
            &[("customer", to)],
            &[("p", "string")],
            false,
            None,
            "s3://warehouse/current",
            Format::Parquet,
        ),
        names(&["p=old"]),
        details(
            &["p=old"],
            &[partition_at(
                "old",
                directory,
                &[("customer", from)],
                Format::Parquet,
            )],
        ),
    ]
}

struct Sample {
    fixture: Fixture,
    chunks: Vec<Range<usize>>,
}

#[derive(Default)]
pub(super) struct HiveNestedProjection(Mutex<Option<Sample>>);
impl Scenario for HiveNestedProjection {
    fn name(&self) -> &'static str {
        "connector/hive-nested-projection"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "row-type",
            secondary: &[
                "collection.array",
                "collection.map",
                "optimizer.column-pruning",
                "object-storage",
                "catalog.planning",
            ],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let rules = root.join("read-rules.json");
        fs::write(
            &rules,
            serde_json::to_vec(&json!({"schemas":[],"tables":[
            {"schema":"sales","table":"items","privileges":["SELECT"],"filter":"customer.allowed = 1"}
        ],"procedures":[]}))?,
        )?;
        let (fixture, launch) = Fixture::start_with(root, |shop| {
            let mut private = shop.clone();
            private.name = "filtered".into();
            private
                .properties
                .insert("hive.security".into(), "file".into());
            private
                .properties
                .insert("security.config-file".into(), rules.display().to_string());
            let mut full = shop.clone();
            full.name = "unpruned".into();
            full.properties
                .insert("hive.projection-pushdown-enabled".into(), "false".into());
            let mut utc = shop.clone();
            utc.name = "utc_hive".into();
            utc.properties
                .insert("hive.parquet.time-zone".into(), "UTC".into());
            vec![private, full, utc]
        })?;
        let (wide, chunks) = siblings()?;
        for (key, bytes) in [
            ("old/one", customer(&[0, 2], &[7])?),
            ("old/two", customer(&[1], &[])?),
            ("missing/data", customer(&[0, 2], &[7])?),
            ("wide/data", wide),
            ("events/data", collections()?),
        ] {
            fixture.storage.replace_object_for_test(LoopbackS3Object {
                bucket: "warehouse".into(),
                key: key.into(),
                bytes,
            })?;
        }
        *self.0.lock().unwrap() = Some(Sample { fixture, chunks });
        Ok(launch)
    }
    fn teardown(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let guard = self.0.lock().unwrap();
        let Sample { fixture: f, chunks } = guard.as_ref().context("Hive nested fixture")?;
        let actor = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &cx.scenario_root().join("reader"),
        )?;
        let mut checks = Vec::new();
        let mut check = |sql: &str,
                         replies: Vec<Reply>,
                         expected: &[Value],
                         leaves: Option<&[usize]>|
         -> Result<()> {
            f.install(replies);
            let mark = f.storage.request_log().len();
            let (columns, rows) = query(&actor, sql).with_context(|| sql.to_owned())?;
            let requests = f.storage.request_log().split_off(mark);
            let reads = requests
                .iter()
                .filter_map(|r| r.delivered().map(|range| (r, range)))
                .collect::<Vec<_>>();
            let accessed = chunks
                .iter()
                .enumerate()
                .filter_map(|(i, chunk)| {
                    reads
                        .iter()
                        .any(|(r, got)| {
                            r.path.ends_with("/wide/data")
                                && got.start < chunk.end
                                && got.end > chunk.start
                        })
                        .then_some(i)
                })
                .collect::<Vec<_>>();
            let ranges = reads.iter().map(|(_, range)| range).collect::<Vec<_>>();
            checks.push(json!({"sql":sql,"columns":columns,"data":rows,"hms":f.observed(),"chunks":chunks,"ranges":ranges,"wide_leaves":accessed}));
            ensure!(rows == expected, "{sql}: {rows:?}");
            ensure!(
                !reads.is_empty()
                    && reads.iter().all(|(r, _)| r
                        .credential_key_id
                        .as_ref()
                        .is_some_and(|v| READERS[1..].contains(&v.as_str()))),
                "unexpected reader for {sql}"
            );
            if let Some(wanted) = leaves {
                ensure!(
                    accessed == wanted,
                    "{sql}: got {accessed:?}, expected {wanted:?}, ranges {ranges:?}"
                );
            }
            Ok(())
        };
        let result = (|| -> Result<()> {
            cx.action(
                "preserve null parents, present all-null rows and unmappable rows across files",
            );
            let city = "struct<city:string>";
            for enabled in [true, false] {
                let prefix = format!("WITH SESSION shop.projection_pushdown_enabled={enabled}");
                check(
                    &format!(
                        "{prefix} SELECT count(customer),count(customer.id),count(customer.city),count(*) FROM shop.sales.items"
                    ),
                    prior("struct<id:int>", ROW, "s3://warehouse/old"),
                    &[json!([2, 1, 0, 3])],
                    None,
                )?;
                check(
                    &format!("{prefix} SELECT customer.city FROM shop.sales.items"),
                    prior("struct<id:int>", ROW, "s3://warehouse/old"),
                    &[json!([null]), json!([null]), json!([null])],
                    None,
                )?;
                check(
                    &format!(
                        "{prefix} SELECT count(customer),count(customer.city),count(*) FROM shop.sales.items"
                    ),
                    prior(city, city, "s3://warehouse/missing"),
                    &[json!([0, 0, 2])],
                    None,
                )?;
                check(
                    &format!("{prefix} SELECT customer.city FROM shop.sales.items"),
                    prior(city, city, "s3://warehouse/missing"),
                    &[json!([null]), json!([null])],
                    None,
                )?;
            }
            for ignore in [false, true] {
                for (test, old, missing) in [("IS NULL", 1, 2), ("IS NOT NULL", 2, 0)] {
                    let sql = format!(
                        "WITH SESSION shop.parquet_ignore_statistics={ignore} SELECT count(*) FROM shop.sales.items WHERE customer {test}"
                    );
                    check(
                        &sql,
                        prior("struct<id:int>", ROW, "s3://warehouse/old"),
                        &[json!([old])],
                        None,
                    )?;
                    check(
                        &sql,
                        prior(city, city, "s3://warehouse/missing"),
                        &[json!([missing])],
                        None,
                    )?;
                }
            }
            cx.action("match physical leaf extents with output fields and a policy-only sibling");
            let wide = || {
                vec![table_at(
                    &[("customer", WIDE)],
                    &[],
                    false,
                    None,
                    "s3://warehouse/wide",
                    Format::Parquet,
                )]
            };
            let ids = &[json!([7]), json!([8])];
            check(
                "SELECT customer.id FROM shop.sales.items ORDER BY 1",
                wide(),
                ids,
                Some(&[0]),
            )?;
            check(
                "SELECT customer.id FROM unpruned.sales.items ORDER BY 1",
                wide(),
                ids,
                Some(&[0, 1, 2]),
            )?;
            check(
                "WITH SESSION unpruned.projection_pushdown_enabled=true SELECT customer.id FROM unpruned.sales.items ORDER BY 1",
                wide(),
                ids,
                Some(&[0]),
            )?;
            check(
                "WITH SESSION shop.parquet_use_column_names=false SELECT customer.city,customer.id,customer.id FROM shop.sales.items ORDER BY 2",
                wide(),
                &[json!(["Paris", 7, 7]), json!(["Seoul", 8, 8])],
                None,
            )?;
            check(
                "SELECT customer.id FROM filtered.sales.items",
                wide(),
                &[json!([7])],
                Some(&[0, 1]),
            )?;
            cx.action("restore map pairs and nullable repeated INT96 values without narrowing through epoch nanos");
            check(
                "WITH SESSION utc_hive.timestamp_precision='NANOSECONDS' SELECT seq,event IS NULL,event.times,attrs FROM utc_hive.sales.items ORDER BY seq",
                vec![table_at(
                    &[
                        ("seq", "int"),
                        ("event", "struct<times:array<timestamp>>"),
                        ("attrs", "map<bigint,bigint>"),
                    ],
                    &[],
                    false,
                    None,
                    "s3://warehouse/events",
                    Format::Parquet,
                )],
                &[
                    json!([1, true, null, null]),
                    json!([2, false, null, {}]),
                    json!([3,false,[],{"1":null}]),
                    json!([4,false,["2500-01-01 00:00:00.123456789",null,"1970-01-01 00:00:00.000000000"],{"1":11,"2":22}]),
                ],
                None,
            )?;
            cx.action("reject a renamed partition field before storage access");
            f.install(prior("struct<uid:int>", ROW, "s3://warehouse/old"));
            let mark = f.storage.request_log().len();
            let pages = actor.execute("SELECT customer.id FROM shop.sales.items")?;
            let last = pages.last().context("missing terminal page")?;
            let error = last.json()?["error"].clone();
            ensure!(
                last.next_uri()?.is_none()
                    && error["errorName"] == "HIVE_PARTITION_SCHEMA_MISMATCH"
                    && error["errorCode"] == 0x0100_0008
                    && error["errorType"] == "EXTERNAL",
                "{error}"
            );
            ensure!(
                f.storage.request_log().len() == mark,
                "storage touched before partition rejection"
            );
            Ok(())
        })();
        fs::write(
            cx.scenario_root().join("nested.json"),
            serde_json::to_vec_pretty(&checks)?,
        )?;
        result
    }
}
