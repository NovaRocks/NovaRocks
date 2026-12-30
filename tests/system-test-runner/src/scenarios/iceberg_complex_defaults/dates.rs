// SPDX-License-Identifier: Apache-2.0

//! External v3 metadata. The REST fixture serves the exact generated document,
//! bypassing the Java ALTER restrictions and the engine's own writer.
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::Path;
use std::sync::{Arc, OnceLock};

use anyhow::{Context, Result, bail, ensure};
use novarocks_iceberg::iceberg::io::FileIO;
use novarocks_iceberg::iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, Datum, ManifestListWriter,
    ManifestWriterBuilder, PartitionSpec, Schema, Struct,
};
use novarocks_iceberg::testkit::{
    http::{RecordedRequest, Reply},
    rest_catalog::RestTestCatalog,
};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::CATALOG;
use crate::actors::sql::{SqlSession, StatementFailure, TrinoValue};
use crate::scenario::{ScenarioDeclaration, definition_input};

pub(super) const FIXTURES: &str = "tests/system-test-runner/fixtures/iceberg-complex-defaults";
const WRITER: &str = include_str!("../../../fixtures/iceberg-complex-defaults/writer.json");
pub(super) const BASE: &str = include_str!("../../../fixtures/iceberg-complex-defaults/table.json");

pub(super) fn declare(declaration: &mut ScenarioDeclaration) {
    declaration
        .owned_inputs
        .push(definition_input(file!(), InputKind::Member));
    for file in [
        "table.json",
        "writer.json",
        "leap.orc",
        "leap.parquet",
        "overflow.orc",
        "overflow.parquet",
        "wide.parquet",
    ] {
        declaration.owned_inputs.push(OwnedInput {
            path: format!("{FIXTURES}/{file}"),
            kind: InputKind::Member,
        });
    }
}

#[derive(Clone, Copy)]
enum Layout {
    Mixed,
    MissingLow,
    Wide,
    Rewritten,
    Overflow(DataFileFormat),
}

impl Layout {
    fn label(self) -> &'static str {
        match self {
            Self::Mixed => "mixed",
            Self::MissingLow => "missing_lower",
            Self::Wide => "wide",
            Self::Rewritten => "rewritten",
            Self::Overflow(DataFileFormat::Orc) => "orc",
            Self::Overflow(_) => "parquet",
        }
    }
}

const LAYOUTS: [Layout; 6] = [
    Layout::Mixed,
    Layout::MissingLow,
    Layout::Wide,
    Layout::Rewritten,
    Layout::Overflow(DataFileFormat::Orc),
    Layout::Overflow(DataFileFormat::Parquet),
];

pub(super) fn catalog(
    root: &Path,
    intercept: impl Fn(&RecordedRequest) -> Option<Reply> + Send + Sync + 'static,
) -> Result<RestTestCatalog> {
    let responses = Arc::new(OnceLock::<BTreeMap<String, Value>>::new());
    let tables = Arc::clone(&responses);
    let catalog = RestTestCatalog::with_interceptor(move |request| {
        if let Some(reply) = intercept(request) {
            return Some(reply);
        }
        let name = request
            .path()
            .strip_prefix("/v1/namespaces/defaults/tables/")?;
        let response = tables.get()?.get(name)?;
        match request.method.as_str() {
            "GET" => Some(Reply::json(200, response)),
            "HEAD" => Some(Reply::status(200)),
            _ => None,
        }
    });
    let evidence = root.join("date-promotion");
    fs::create_dir_all(&evidence)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut prepared = BTreeMap::new();
    for precision in [6, 9] {
        for layout in LAYOUTS {
            let name = format!("dates_{}_{precision}", layout.label());
            let response = runtime.block_on(prepare(&catalog, &name, precision, layout))?;
            fs::write(
                evidence.join(format!("{name}.json")),
                serde_json::to_vec_pretty(&response)?,
            )?;
            prepared.insert(name, response);
        }
    }
    runtime.block_on(super::buyers::prepare(&catalog, &mut prepared, &evidence))?;
    responses
        .set(prepared)
        .expect("initialize date tables once");
    Ok(catalog)
}

fn sample(overflow: bool, format: DataFileFormat) -> (&'static str, &'static [u8]) {
    match (overflow, format) {
        (false, DataFileFormat::Orc) => (
            "orc",
            include_bytes!("../../../fixtures/iceberg-complex-defaults/leap.orc"),
        ),
        (true, DataFileFormat::Orc) => (
            "orc",
            include_bytes!("../../../fixtures/iceberg-complex-defaults/overflow.orc"),
        ),
        (false, DataFileFormat::Parquet) => (
            "parquet",
            include_bytes!("../../../fixtures/iceberg-complex-defaults/leap.parquet"),
        ),
        (true, DataFileFormat::Parquet) => (
            "parquet",
            include_bytes!("../../../fixtures/iceberg-complex-defaults/overflow.parquet"),
        ),
        _ => unreachable!(),
    }
}

async fn prepare(
    catalog: &RestTestCatalog,
    name: &str,
    precision: u8,
    layout: Layout,
) -> Result<Value> {
    let dir = catalog.path().join(name);
    fs::create_dir_all(&dir)?;
    let location = format!("{}/{name}", catalog.warehouse());
    let mut table: Value = serde_json::from_str(BASE)?;
    table["location"] = json!(location);
    table["table-uuid"] = json!(uuid::Uuid::now_v7().to_string());
    let mut promoted = table["schemas"][0].clone();
    promoted["schema-id"] = json!(1);
    promoted["fields"][0]["type"] = json!(if precision == 6 {
        "timestamp"
    } else {
        "timestamp_ns"
    });
    table["schemas"]
        .as_array_mut()
        .context("schemas")?
        .push(promoted);
    table["current-schema-id"] = json!(1);
    let schema_id = usize::from(matches!(layout, Layout::Rewritten));
    let schema: Schema = serde_json::from_value(table["schemas"][schema_id].clone())?;
    let io = FileIO::new_with_fs();
    let mut writer = ManifestWriterBuilder::new(
        io.new_output(format!("{location}/data.avro"))?,
        Some(77),
        Arc::new(schema),
        PartitionSpec::unpartition_spec(),
    )
    .build_v3_data();
    let inputs: Vec<_> = match layout {
        Layout::Overflow(format) => vec![(true, format)],
        Layout::Wide => vec![
            (false, DataFileFormat::Orc),
            (true, DataFileFormat::Parquet),
        ],
        _ => vec![
            (false, DataFileFormat::Orc),
            (false, DataFileFormat::Parquet),
        ],
    };
    let record: Value = serde_json::from_str(WRITER)?;
    let rows = 2 * inputs.len();
    for (overflow, format) in inputs {
        let wide = matches!(layout, Layout::Wide) && overflow;
        let (ext, bytes) = if wide {
            (
                "parquet",
                include_bytes!("../../../fixtures/iceberg-complex-defaults/wide.parquet")
                    .as_slice(),
            )
        } else {
            sample(overflow, format)
        };
        let source = &record[if wide {
            "wide"
        } else if overflow {
            "overflow"
        } else {
            "leap"
        }];
        let day = if overflow { 120530i32 } else { 11016 };
        let bound = u32::from_be_bytes(day.to_le_bytes());
        ensure!(
            source["days"] == day
                && source["bound-le"] == format!("{bound:08x}")
                && source["sha256"][ext] == format!("{:x}", Sha256::digest(bytes)),
            "DATE writer mismatch"
        );
        fs::write(dir.join(format!("data.{ext}")), bytes)?;
        let bounds = HashMap::from([(1, Datum::date(day))]);
        let mut file = DataFileBuilder::default();
        file.file_path(format!("{location}/data.{ext}"))
            .file_format(format)
            .file_size_in_bytes(bytes.len() as u64)
            .record_count(2)
            .partition(Struct::empty())
            .content(DataContentType::Data)
            .value_counts(HashMap::from([(1, 2)]))
            .null_value_counts(HashMap::from([(1, u64::from(!wide))]))
            .upper_bounds(bounds.clone());
        if wide {
            ensure!(
                source["lower-days"] == 11016 && source["lower-bound-le"] == "082b0000",
                "DATE lower bound mismatch"
            );
            file.lower_bounds(HashMap::from([(1, Datum::date(11016))]));
        } else if !matches!(layout, Layout::MissingLow) {
            file.lower_bounds(bounds);
        }
        writer.add_file(file.build()?, 1)?;
    }
    finish(table, &dir, writer, rows, schema_id).await
}

pub(super) async fn finish(
    mut table: Value,
    dir: &Path,
    writer: novarocks_iceberg::iceberg::spec::ManifestWriter,
    rows: usize,
    schema_id: usize,
) -> Result<Value> {
    let location = table["location"].as_str().context("location")?.to_owned();
    let io = FileIO::new_with_fs();
    let manifest = writer.write_manifest_file().await?;
    let list_path = format!("{location}/list.avro");
    let mut list = ManifestListWriter::v3(
        io.new_output(&list_path)?.writer().await?,
        77,
        None,
        1,
        Some(0),
    );
    list.add_manifests([manifest].into_iter())?;
    ensure!(
        list.next_row_id() == Some(rows as u64),
        "incorrect v3 row range"
    );
    list.close().await?;
    table["next-row-id"] = json!(rows);
    let snapshot = &mut table["snapshots"][0];
    snapshot["manifest-list"] = json!(list_path);
    snapshot["added-rows"] = json!(rows);
    snapshot["schema-id"] = json!(schema_id);
    snapshot["summary"]["total-records"] = json!(rows.to_string());
    fs::write(dir.join("v2.metadata.json"), serde_json::to_vec(&table)?)?;
    Ok(json!({"metadata-location":format!("{location}/v2.metadata.json"), "metadata":table}))
}

pub(super) fn fails(sql: &mut SqlSession, statement: &str, name: &str) -> Result<()> {
    let failure = sql
        .execute(statement)
        .expect_err("unreadable Iceberg input");
    let StatementFailure::Trino(error) = &failure else {
        bail!("{statement}: {failure}")
    };
    ensure!(
        error.error_name == name && error.error_type == "USER_ERROR",
        "{statement}: {error:?}"
    );
    Ok(())
}

pub(super) fn verify(sql: &mut SqlSession) -> Result<()> {
    for precision in [6, 9] {
        let leap = "2000-02-29 00:00:00";
        let far = "2300-01-01 00:00:00";
        for layout in LAYOUTS {
            let table = format!("{CATALOG}.defaults.dates_{}_{precision}", layout.label());
            let select = format!("SELECT d FROM {table} ORDER BY d NULLS LAST");
            let show = format!("SHOW STATS FOR {table}");
            if matches!(layout, Layout::Rewritten) {
                for statement in [select, show] {
                    fails(sql, &statement, "NOT_SUPPORTED")?;
                }
                continue;
            }
            let bounds = sql.execute(&show).with_context(|| show.clone())?;
            let row = bounds
                .rows
                .iter()
                .find(|r| r[0] == TrinoValue::Text("d".into()))
                .context("DATE statistics")?;
            let midnight = |date: &str| TrinoValue::Text(format!("{date}.000000"));
            let overflow = matches!(layout, Layout::Overflow(_));
            let low = if matches!(layout, Layout::MissingLow) || overflow && precision == 9 {
                TrinoValue::Null
            } else {
                midnight(if overflow { far } else { leap })
            };
            let high = if overflow || matches!(layout, Layout::Wide) {
                if precision == 9 {
                    TrinoValue::Null
                } else {
                    midnight(far)
                }
            } else {
                midnight(leap)
            };
            ensure!(row[5..] == [low, high], "{show}: {row:?}");
            if matches!(layout, Layout::Wide) {
                continue;
            }
            if overflow && precision == 9 {
                fails(sql, &select, "GENERIC_USER_ERROR")?;
                continue;
            }
            let data = sql.execute(&select).with_context(|| select.clone())?;
            let date = if overflow { far } else { leap };
            let value = TrinoValue::Text(format!("{date}.{}", "0".repeat(precision)));
            let copies = if overflow { 1 } else { 2 };
            let mut expected = vec![vec![value.clone()]; copies];
            expected.extend(vec![vec![TrinoValue::Null]; copies]);
            ensure!(
                data.columns[0].type_name == format!("timestamp({precision})")
                    && data.rows == expected,
                "{select}: {data:?}"
            );
            let filtered = sql.execute(format!(
                "SELECT d FROM {table} WHERE d = TIMESTAMP '{date}'"
            ))?;
            ensure!(
                filtered.rows == vec![vec![value]; copies],
                "DATE predicate {table}: {filtered:?}"
            );
        }
    }
    Ok(())
}
