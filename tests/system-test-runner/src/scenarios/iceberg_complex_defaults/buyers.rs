// SPDX-License-Identifier: Apache-2.0

//! Serve old writer files under successive v3 declarations. Empty objects
//! and nested DATE changes must reach the reader without a Java round trip.
use anyhow::{Context, Result, ensure};
use novarocks_iceberg::iceberg::io::FileIO;
use novarocks_iceberg::iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, Datum, ManifestWriterBuilder, PartitionSpec,
    Schema, Struct,
};
use novarocks_iceberg::testkit::rest_catalog::RestTestCatalog;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use super::{CATALOG, dates};
use crate::actors::sql::{SqlSession, TrinoValue};
use crate::scenario::{ScenarioDeclaration, definition_input};

const RECORD: &str = include_str!("../../../fixtures/iceberg-complex-defaults/buyers.json");
macro_rules! sample {
    ($name:literal) => {
        (
            $name,
            include_bytes!(concat!(
                "../../../fixtures/iceberg-complex-defaults/",
                $name
            ))
            .as_slice(),
        )
    };
}
const FILES: &[(&str, &[u8])] = &[
    sample!("buyer_missing.orc"),
    sample!("buyer_missing.parquet"),
    sample!("buyer_empty.orc"),
    sample!("buyer_stripes.orc"),
    sample!("buyer_city.orc"),
    sample!("buyer_city.parquet"),
    sample!("buyer_joined.orc"),
    sample!("buyer_joined.parquet"),
    sample!("buyer_far.orc"),
    sample!("buyer_far.parquet"),
];

pub(super) fn declare(declaration: &mut ScenarioDeclaration) {
    declaration
        .owned_inputs
        .push(definition_input(file!(), InputKind::Member));
    for name in FILES.iter().map(|f| f.0).chain(["buyers.json"]) {
        declaration.owned_inputs.push(OwnedInput {
            path: format!("{}/{name}", dates::FIXTURES),
            kind: InputKind::Member,
        });
    }
}

pub(super) async fn prepare(
    catalog: &RestTestCatalog,
    responses: &mut BTreeMap<String, Value>,
    evidence: &Path,
) -> Result<()> {
    let inputs: Value = serde_json::from_str(RECORD)?;
    let io = FileIO::new_with_fs();
    for (label, case) in inputs["tables"].as_object().context("buyer cases")? {
        let name = format!("buyers_{label}");
        let dir = catalog.path().join(&name);
        fs::create_dir_all(&dir)?;
        let location = format!("{}/{name}", catalog.warehouse());
        let mut table: Value = serde_json::from_str(dates::BASE)?;
        table["location"] = json!(location);
        table["table-uuid"] = json!(uuid::Uuid::now_v7().to_string());
        table["schemas"] = case["schemas"].clone();
        let schemas = case["schemas"].as_array().context("buyer schemas")?;
        let current = schemas.last().context("target")?;
        table["current-schema-id"] = current["schema-id"].clone();
        let buyer = &current["fields"][1];
        let fields = buyer["type"]["fields"].as_array().context("buyer fields")?;
        table["last-column-id"] = fields.last().context("latest member")?["id"].clone();
        match label.as_str() {
            "absent" | "present" | "stripes" => ensure!(
                buyer["initial-default"]
                    == if label != "absent" {
                        json!({})
                    } else {
                        Value::Null
                    }
                    && fields[0]["initial-default"] == 1,
                "missing-parent declaration {label}"
            ),
            "city_6" | "city_9" => ensure!(
                fields[1]["initial-default"] == "2024-02-29T00:00:00"
                    && fields[1]["write-default"] == "2024-03-01T00:00:00",
                "promoted defaults {label}"
            ),
            _ => {}
        }
        let schema: Schema = serde_json::from_value(schemas[0].clone())?;
        let mut writer = ManifestWriterBuilder::new(
            io.new_output(format!("{location}/data.avro"))?,
            Some(77),
            Arc::new(schema),
            PartitionSpec::unpartition_spec(),
        )
        .build_v3_data();
        let input = case["input"].as_str().context("input")?;
        let prefix = format!("buyer_{input}.");
        let mut rows = 0;
        for &(file, bytes) in FILES.iter().filter(|f| f.0.starts_with(&prefix)) {
            ensure!(
                inputs["sha256"][file] == format!("{:x}", Sha256::digest(bytes)),
                "unexpected {file}"
            );
            fs::write(dir.join(file), bytes)?;
            let format = if file.ends_with(".orc") {
                DataFileFormat::Orc
            } else {
                DataFileFormat::Parquet
            };
            let count = if input == "stripes" { 4 } else { 2 };
            let mut data = DataFileBuilder::default();
            data.file_path(format!("{location}/{file}"))
                .file_format(format)
                .file_size_in_bytes(bytes.len() as u64)
                .record_count(count)
                .partition(Struct::empty())
                .content(DataContentType::Data);
            if matches!(input, "joined" | "far") {
                let day = if input == "far" { 120530 } else { 19782 };
                let bounds = HashMap::from([(5, Datum::date(day))]);
                data.lower_bounds(bounds.clone()).upper_bounds(bounds);
            }
            writer.add_file(data.build()?, 1)?;
            rows += count as usize;
        }
        ensure!(
            rows == if input == "empty" { 2 } else { 4 },
            "incomplete input {input}"
        );
        let response = dates::finish(table, &dir, writer, rows, 0).await?;
        fs::write(
            evidence.join(format!("{name}.json")),
            serde_json::to_vec_pretty(&response)?,
        )?;
        responses.insert(name, response);
    }
    Ok(())
}

pub(super) fn verify(sql: &mut SqlSession) -> Result<()> {
    use TrinoValue::{Integer, Null, Row, Text};
    let table = |label: &str| format!("{CATALOG}.defaults.buyers_{label}");
    let check =
        |sql: &mut SqlSession, statement: String, expected: Vec<Vec<TrinoValue>>| -> Result<()> {
            let result = sql.execute(&statement).with_context(|| statement.clone())?;
            ensure!(result.rows == expected, "{statement}: {result:?}");
            Ok(())
        };
    for (label, present) in [("absent", false), ("present", true)] {
        let name = table(label);
        let root = if present { Row(vec![Integer(1)]) } else { Null };
        let leaf = if present { Integer(1) } else { Null };
        check(
            sql,
            format!("SELECT buyer, buyer.tier FROM {name}"),
            vec![vec![root, leaf.clone()]; 4],
        )?;
        check(
            sql,
            format!("SELECT buyer.tier FROM {name}"),
            vec![vec![leaf]; 4],
        )?;
        check(
            sql,
            format!("SELECT count(*) FROM {name} WHERE buyer.tier = 1"),
            vec![vec![Integer(if present { 4 } else { 0 })]],
        )?;
        check(
            sql,
            format!("SELECT order_id FROM {name} WHERE buyer.tier IS NULL ORDER BY order_id"),
            if present {
                vec![]
            } else {
                vec![
                    vec![Integer(11)],
                    vec![Integer(11)],
                    vec![Integer(12)],
                    vec![Integer(12)],
                ]
            },
        )?;
    }
    // The new parent and its child come from initial defaults. The projected
    // order_id is physically present, with stripe ranges 11..12 and 13..14.
    let stripes = table("stripes");
    let select = format!("SELECT order_id, buyer.tier FROM {stripes} WHERE order_id = 14");
    check(sql, select.clone(), vec![vec![Integer(14), Integer(1)]])?;
    let profile = sql.execute(format!("EXPLAIN ANALYZE {select}"))?;
    for counter in [
        "ConnectorFileOrcStripesConsidered=2",
        "ConnectorFileOrcStripesPruned=1",
        "ConnectorFileOrcStripesOpened=1",
    ] {
        ensure!(
            profile.rows.iter().flatten().any(|value| {
                matches!(value, Text(line) if line.split_whitespace().any(|word| word == counter))
            }),
            "missing {counter} in {profile:?}"
        );
    }
    check(
        sql,
        format!(
            "SELECT order_id FROM {stripes} WHERE order_id > 12 OR buyer.tier = 1 ORDER BY order_id"
        ),
        vec![
            vec![Integer(11)],
            vec![Integer(12)],
            vec![Integer(13)],
            vec![Integer(14)],
        ],
    )?;
    let empty = table("empty");
    check(
        sql,
        format!("SELECT order_id FROM {empty} ORDER BY order_id"),
        vec![vec![Integer(11)], vec![Integer(12)]],
    )?;
    check(
        sql,
        format!("SELECT count(*) FROM {empty}"),
        vec![vec![Integer(2)]],
    )?;
    for query in ["buyer", "buyer.tier"] {
        dates::fails(
            sql,
            &format!("SELECT {query} FROM {empty}"),
            "NOT_SUPPORTED",
        )?;
    }
    dates::fails(
        sql,
        &format!("SELECT order_id FROM {empty} WHERE buyer.tier = 1"),
        "NOT_SUPPORTED",
    )?;
    for precision in [6, 9] {
        for source in ["joined", "city", "far"] {
            let name = table(&format!("{source}_{precision}"));
            let single = format!("SELECT buyer.joined FROM {name} ORDER BY order_id");
            if source == "far" && precision == 9 {
                dates::fails(sql, &single, "GENERIC_USER_ERROR")?;
                continue;
            }
            let day = if source == "far" {
                "2300-01-01"
            } else {
                "2024-02-29"
            };
            let value = Text(format!("{day} 00:00:00.{}", "0".repeat(precision)));
            let mut fields = vec![value.clone()];
            if source == "city" {
                fields.insert(0, Text("CN".into()));
                check(
                    sql,
                    format!("SELECT order_id FROM {name} WHERE buyer.city = 'CN'"),
                    vec![vec![Integer(11)]; 2],
                )?;
                for (day, expected) in [
                    ("2024-02-29", vec![vec![Integer(11)]; 2]),
                    ("2024-03-01", vec![]),
                ] {
                    check(
                        sql,
                        format!(
                            "SELECT order_id FROM {name} WHERE buyer.joined = TIMESTAMP '{day} 00:00:00.{}'",
                            "0".repeat(precision)
                        ),
                        expected,
                    )?;
                }
            }
            check(
                sql,
                format!("SELECT buyer.joined FROM {name} WHERE order_id = 11"),
                vec![vec![value.clone()]; 2],
            )?;
            check(
                sql,
                format!("SELECT buyer.joined FROM {name} WHERE order_id = 12"),
                vec![vec![Null]; 2],
            )?;
            let result = sql.execute(&single).with_context(|| single.clone())?;
            ensure!(
                result.columns[0].type_name == format!("timestamp({precision})")
                    && result.rows == [vec![value.clone()], vec![value], vec![Null], vec![Null]],
                "{single}: {result:?}"
            );
            let root = Row(fields);
            check(
                sql,
                format!("SELECT buyer FROM {name} ORDER BY order_id"),
                vec![vec![root.clone()], vec![root], vec![Null], vec![Null]],
            )?;
        }
    }
    Ok(())
}
