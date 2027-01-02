// SPDX-License-Identifier: Apache-2.0

//! Independently encoded Parquet files, one real HMS protocol peer and
//! worker-local object reads. No external catalogs or prepared tables.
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
use arrow_array::{
    ArrayRef, Decimal128Array, Int32Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray,
};
use novarocks_cluster_harness::loopback_s3::LoopbackS3Object;
use parquet::{
    arrow::ArrowWriter,
    data_type::{Int32Type, Int96, Int96Type},
    file::writer::SerializedFileWriter,
    schema::parser::parse_message_type,
};
use serde_json::{Value, json};
use std::{
    fs,
    path::Path,
    sync::{Arc, Mutex},
};

const LEGACY: &str = "s3://warehouse/legacy";
const ADJUSTED: &str = "s3://warehouse/adjusted";
const OLD: &str = "s3://warehouse/older";
const EVENT: &[(&str, &str)] = &[("id", "bigint"), ("event_at", "timestamp")];
const UNITS: &[(&str, &str)] = &[
    ("wall", "timestamp"),
    ("millis", "timestamp"),
    ("micros", "timestamp"),
    ("nanos", "timestamp"),
];

fn legacy_file() -> Result<Vec<u8>> {
    let schema =
        parse_message_type("message sample { required int32 id; optional int96 event_at; }")?;
    let mut file = SerializedFileWriter::new(Vec::new(), Arc::new(schema), Default::default())?;
    let time = |low, high, day| {
        let mut t = Int96::new();
        t.set_data(low, high, day);
        t
    };
    // First day of 2500, one nanosecond before 1970, and a rounding carry.
    let far = time(123_456_789, 0, 2_634_167);
    let before = time(u32::MAX, u32::MAX, 2_440_588);
    let carry = time(999_999_500, 0, 2_440_588);
    for (ids, times, levels) in [
        ([1, 2], vec![far], [1, 0]),
        ([3, 4], vec![before, carry], [1, 1]),
    ] {
        let mut group = file.next_row_group()?;
        let mut id = group.next_column()?.context("missing id")?;
        id.typed::<Int32Type>().write_batch(&ids, None, None)?;
        id.close()?;
        let mut ts = group.next_column()?.context("missing timestamp")?;
        ts.typed::<Int96Type>()
            .write_batch(&times, Some(&levels), None)?;
        ts.close()?;
        group.close()?;
    }
    Ok(file.into_inner()?)
}

fn arrow_file<const N: usize>(fields: [(&str, ArrayRef); N]) -> Result<Vec<u8>> {
    let batch = RecordBatch::try_from_iter(fields)?;
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None)?;
    writer.write(&batch)?;
    Ok(writer.into_inner()?)
}

fn evolved() -> Vec<Reply> {
    let columns = &[
        ("amount", "bigint"),
        ("units", "bigint"),
        ("price", "decimal(2,1)"),
        ("label", "varchar(2)"),
        ("added", "timestamp"),
        ("ignored", "boolean"),
        ("created", "timestamp"),
    ];
    let old = &[
        ("units", "int"),
        ("amount", "int"),
        ("price", "decimal(3,2)"),
        ("label", "string"),
        ("deleted", "string"),
        ("ignored", "binary"),
        ("created", "string"),
    ];
    vec![
        table_at(
            columns,
            &[("p", "string")],
            false,
            None,
            "s3://warehouse/current",
            Format::Parquet,
        ),
        names(&["p=one"]),
        details(
            &["p=one"],
            &[partition_at("one", OLD, old, Format::Parquet)],
        ),
    ]
}

#[derive(Default)]
pub(super) struct HiveTemporalFiles(Mutex<Option<Fixture>>);
impl Scenario for HiveTemporalFiles {
    fn name(&self) -> &'static str {
        "connector/hive-temporal-files"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "sql.cast",
            secondary: &[
                "decimal",
                "scalar-function.temporal",
                "catalog.planning",
                "object-storage",
            ],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        declaration(file!())
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let (fixture, launch) = Fixture::start_with(root, |base| {
            [("utc_hive", "UTC"), ("west", "America/Los_Angeles")]
                .into_iter()
                .map(|(name, zone)| {
                    let mut catalog = base.clone();
                    catalog.name = name.into();
                    catalog
                        .properties
                        .insert("hive.parquet.time-zone".into(), zone.into());
                    catalog
                })
                .collect()
        })?;
        let put = |key: &str, bytes| {
            fixture.storage.replace_object_for_test(LoopbackS3Object {
                bucket: "warehouse".into(),
                key: key.into(),
                bytes,
            })
        };
        put("legacy/times", legacy_file()?)?;
        put(
            "older/data",
            arrow_file([
                ("units", Arc::new(Int32Array::from(vec![2]))),
                ("AMOUNT", Arc::new(Int32Array::from(vec![25]))),
                (
                    "price",
                    Arc::new(Decimal128Array::from(vec![1249]).with_precision_and_scale(4, 3)?),
                ),
                ("label", Arc::new(StringArray::from(vec!["é山z"]))),
                (
                    "created",
                    Arc::new(StringArray::from(vec!["1899-12-31 23:59:59"])),
                ),
            ])?,
        )?;
        put(
            "adjusted/data",
            arrow_file([
                (
                    "wall",
                    Arc::new(TimestampMicrosecondArray::from(vec![123_456])),
                ),
                (
                    "millis",
                    Arc::new(TimestampMillisecondArray::from(vec![123]).with_timezone("UTC")),
                ),
                (
                    "micros",
                    Arc::new(TimestampMicrosecondArray::from(vec![123_456]).with_timezone("UTC")),
                ),
                (
                    "nanos",
                    Arc::new(
                        TimestampNanosecondArray::from(vec![123_456_789]).with_timezone("UTC"),
                    ),
                ),
            ])?,
        )?;
        *self.0.lock().unwrap() = Some(fixture);
        Ok(launch)
    }

    fn teardown(&self) -> Result<()> {
        self.0.lock().unwrap().take();
        Ok(())
    }
    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        require_three_backends(cx)?;
        let guard = self.0.lock().unwrap();
        let f = guard.as_ref().context("Hive time fixture")?;
        let actor = TrinoClient::new(
            cx.trino_port(),
            "reader",
            cx.deadline(),
            &cx.scenario_root().join("reader"),
        )?;
        let mut checks = Vec::new();
        let mut check = |sql: &str,
                         replies: Vec<Reply>,
                         types: &[&str],
                         expected: &[Value]|
         -> Result<()> {
            f.install(replies);
            let mark = f.storage.request_log().len();
            let (columns, rows) = query(&actor, sql).with_context(|| sql.to_owned())?;
            let requests = f.storage.request_log().split_off(mark);
            let reads = requests
                .iter()
                .filter(|r| {
                    r.method == "GET" && r.path.matches('/').count() >= 3 && r.bytes_written > 0
                })
                .collect::<Vec<_>>();
            checks.push(json!({"sql":sql,"columns":columns,"data":rows,"hms":f.observed(),"reads":reads.len()}));
            ensure!(rows == expected, "{sql}: {rows:?}");
            let actual = columns
                .iter()
                .map(|c| c["type"].as_str().unwrap_or_default())
                .collect::<Vec<_>>();
            ensure!(actual == types, "{sql}: {actual:?}");
            ensure!(
                reads.len() == 1
                    && reads[0]
                        .credential_key_id
                        .as_ref()
                        .is_some_and(|v| READERS[1..].contains(&v.as_str())),
                "unexpected object reads for {sql}"
            );
            Ok(())
        };
        let mut failures = Vec::new();
        let result = (|| -> Result<()> {
            cx.action(
                "read original INT96 across row groups and retain the adjacent row id and SQL type",
            );
            for (unit, signature, far, before, carry) in [
                (
                    "MILLISECONDS",
                    "timestamp(3)",
                    "2500-01-01 00:00:00.123",
                    "1970-01-01 00:00:00.000",
                    "1970-01-01 00:00:01.000",
                ),
                (
                    "MICROSECONDS",
                    "timestamp(6)",
                    "2500-01-01 00:00:00.123457",
                    "1970-01-01 00:00:00.000000",
                    "1970-01-01 00:00:01.000000",
                ),
                (
                    "NANOSECONDS",
                    "timestamp(9)",
                    "2500-01-01 00:00:00.123456789",
                    "1969-12-31 23:59:59.999999999",
                    "1970-01-01 00:00:00.999999500",
                ),
            ] {
                check(
                    &format!(
                        "WITH SESSION utc_hive.timestamp_precision='{unit}' SELECT id,event_at FROM utc_hive.sales.items ORDER BY id"
                    ),
                    vec![table_at(EVENT, &[], false, None, LEGACY, Format::Parquet)],
                    &["bigint", signature],
                    &[
                        json!([1, far]),
                        json!([2, null]),
                        json!([3, before]),
                        json!([4, carry]),
                    ],
                )?;
            }
            for ignore in [false, true] {
                check(
                    &format!(
                        "WITH SESSION utc_hive.timestamp_precision='NANOSECONDS', utc_hive.parquet_ignore_statistics={ignore} SELECT id,event_at FROM utc_hive.sales.items WHERE event_at >= TIMESTAMP '2500-01-01 00:00:00.123456789'"
                    ),
                    vec![table_at(EVENT, &[], false, None, LEGACY, Format::Parquet)],
                    &["bigint", "timestamp(9)"],
                    &[json!([1, "2500-01-01 00:00:00.123456789"])],
                )?;
            }
            cx.action("apply the worker time zone only to adjusted INT64 timestamps");
            check(
                "WITH SESSION west.timestamp_precision='NANOSECONDS' SELECT wall,millis,micros,nanos FROM west.sales.items",
                vec![table_at(UNITS, &[], false, None, ADJUSTED, Format::Parquet)],
                &["timestamp(9)"; 4],
                &[json!([
                    "1970-01-01 00:00:00.123456000",
                    "1969-12-31 16:00:00.123000000",
                    "1969-12-31 16:00:00.123456000",
                    "1969-12-31 16:00:00.123456789"
                ])],
            )?;
            cx.action("preserve intermediate rounding, missing fields, reversed columns and a filter-only input");
            check(
                "SELECT amount,price,label,added,p FROM utc_hive.sales.items WHERE units=2",
                evolved(),
                &[
                    "bigint",
                    "decimal(2, 1)",
                    "varchar(2)",
                    "timestamp(3)",
                    "varchar",
                ],
                &[json!([25, "1.3", "é山", null, "one"])],
            )?;
            check(
                "WITH SESSION utc_hive.parquet_use_column_names=false SELECT amount FROM utc_hive.sales.items",
                evolved(),
                &["bigint"],
                &[json!([2])],
            )?;
            cx.action("distinguish a schema error before storage from a historical timestamp error during decoding");
            for (sql, expected, code, needs_file) in [
                (
                    "SELECT ignored FROM utc_hive.sales.items",
                    "HIVE_PARTITION_SCHEMA_MISMATCH",
                    0x0100_0008,
                    false,
                ),
                (
                    "SELECT created FROM utc_hive.sales.items",
                    "HIVE_INVALID_TIMESTAMP_COERCION",
                    0x0100_002b,
                    true,
                ),
            ] {
                f.install(evolved());
                let mark = f.storage.request_log().len();
                let pages = actor.execute(sql)?;
                let terminal = pages.last().context("missing terminal page")?;
                let error = terminal.json()?["error"].clone();
                let requests = f.storage.request_log().split_off(mark);
                let read = requests.iter().any(|r| {
                    r.method == "GET" && r.path.ends_with("/older/data") && r.bytes_written > 0
                });
                failures.push(json!({"sql":sql,"error":error,"read":read}));
                ensure!(
                    terminal.next_uri()?.is_none()
                        && error["errorName"] == expected
                        && error["errorCode"] == code
                        && error["errorType"] == "EXTERNAL",
                    "{sql}: {error}"
                );
                ensure!(
                    read == needs_file && (needs_file || requests.is_empty()),
                    "{sql}: unexpected file access"
                );
            }
            Ok(())
        })();
        checks.extend(failures);
        fs::write(
            cx.scenario_root().join("temporal.json"),
            serde_json::to_vec_pretty(&checks)?,
        )?;
        result
    }
}
