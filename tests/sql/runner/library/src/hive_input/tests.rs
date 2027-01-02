// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use serde_json::{Value, json};

fn receipt() -> Value {
    let id = "cadabcdeabcd4b7aa5097bc1ba0ed98a";
    let schema = format!("sales_{id}");
    let mut value = json!({
        "version": 1, "run_id": id, "schema": schema, "objects": {}, "catalogs": {},
        "endpoints": {"network": "shared", "hms": "thrift://hms:9083", "s3": "http://minio:9000",
            "hms_host": "thrift://localhost:28005", "s3_host": "http://localhost:28004"}
    });
    for (alias, catalog, uuid) in [
        (
            "hive",
            "hive".into(),
            "8a63ec94-11ca-41d8-b204-7a3567600651",
        ),
        (
            "hive_named",
            format!("nrh_{id}"),
            "02e8f162-cfaf-4f83-8c33-dfdc9b824089",
        ),
    ] {
        let root = format!("s3a://warehouse/nr-hive/{id}/{alias}");
        let another_bucket = format!("s3a://novarocks/nr-hive/{id}/{alias}/run-17");
        let pointer = format!("{root}/refunds/metadata/v2.metadata.json");
        value["catalogs"][alias] = json!({
            "catalog": catalog, "schema": schema,
            "projected_orders": {"location": format!("{root}/projected")},
            "flat_orders": {"location": format!("{root}/flat")},
            "scalar_orders": {"location": format!("{root}/scalar")},
            "orders": {"location": format!("{root}/orders"), "partitions": {
                "ds=2025-12-31": {"location": format!("{root}/orders/old")},
                "ds=2026-01-01": {"location": another_bucket}
            }},
            "refunds": {"metadata_location": pointer, "table_uuid": uuid, "snapshot_id": 42},
        });
        for file in [
            format!("{root}/projected/cn/03/2024/02/29/a/data.parquet"),
            format!("{root}/flat/data.parquet"),
            format!("{root}/scalar/data.parquet"),
            format!("{root}/orders/old/data.orc"),
            format!("{another_bucket}/data.parquet"),
            pointer,
        ] {
            value["objects"][file.replacen("s3a:", "s3:", 1)] = json!({"size": 200});
        }
    }
    value
}

pub(crate) fn prepared() -> PreparedInput {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("ready.json");
    std::fs::write(&file, receipt().to_string()).unwrap();
    PreparedInput::load(&file).unwrap()
}

#[test]
fn each_catalog_uses_its_own_hms_name_and_only_references_credentials() {
    let root = tempfile::tempdir().unwrap();
    let input = prepared();
    input.install(root.path()).unwrap();
    for alias in CATALOGS {
        let contents =
            std::fs::read_to_string(root.path().join(format!("{alias}.properties"))).unwrap();
        assert!(contents.contains("hive.security=read-only"));
        assert!(contents.contains("NOVA_TRINO_S3_SECRET_KEY"));
        assert!(!contents.contains("iceberg"));
        let named = contents
            .lines()
            .find_map(|line| line.strip_prefix("hive.metastore.thrift.catalog-name="));
        let expected = format!("nrh_{}", input.receipt.run_id);
        assert_eq!(named, (alias == "hive_named").then_some(expected.as_str()));
    }
}

#[test]
fn prepared_input_rejects_crossed_catalogs_missing_objects_and_shared_pointers() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("ready.json");
    let reject = |value: Value| {
        std::fs::write(&file, value.to_string()).unwrap();
        PreparedInput::load(&file).unwrap_err()
    };
    let mut crossed = receipt();
    crossed["catalogs"]["hive_named"]["catalog"] = json!("hive");
    assert!(reject(crossed).to_string().contains("wrong HMS catalog"));
    let mut missing = receipt();
    missing["objects"]
        .as_object_mut()
        .unwrap()
        .retain(|key, _| !key.contains("/hive_named/run-17/"));
    assert!(
        reject(missing)
            .to_string()
            .contains("missing prepared data")
    );
    let mut shared = receipt();
    shared["catalogs"]["hive_named"]["refunds"]["table_uuid"] =
        shared["catalogs"]["hive"]["refunds"]["table_uuid"].clone();
    assert!(
        reject(shared)
            .to_string()
            .contains("share an Iceberg identity")
    );
}

#[test]
fn two_pairs_follow_the_receipt_without_crossing_hms_catalogs() {
    let prepared = prepared();
    for mode in [Mixed::Direct, Mixed::Both] {
        let input = prepared.for_batch(Some(mode));
        for (hive, iceberg) in PAIRS {
            for side in [Side::Target, Side::Reference] {
                let orders = input.properties(hive, side);
                let refunds = input.properties(iceberg, side);
                let named = (hive == "hive_named").then_some(&input.receipt.catalogs[hive].catalog);
                for map in [&orders, &refunds] {
                    assert_eq!(map.get("hive.metastore.thrift.catalog-name"), named);
                }
                assert_eq!(orders["connector.name"], "hive");
                assert_eq!(refunds["iceberg.catalog.type"], "hive_metastore");
                assert!(!refunds.contains_key("hive.security"));
                assert_eq!(
                    orders.get("hive.iceberg-catalog-name").map(String::as_str),
                    (mode == Mixed::Both).then_some(iceberg)
                );
                assert_eq!(
                    refunds.get("iceberg.hive-catalog-name").map(String::as_str),
                    (mode == Mixed::Both).then_some(hive)
                );
            }
        }
    }
}
