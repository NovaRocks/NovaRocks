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

use std::fs;

use super::*;

#[test]
fn hms_preconfiguration_writes_the_trino_catalog_type_for_both_roles() {
    let temporary = tempfile::tempdir().unwrap();
    let env_file = temporary.path().join("env.sh");
    fs::write(&env_file, "").unwrap();
    let config = RunnerConfig {
        values: [
            ("fixture_env_file", env_file.to_str().unwrap()),
            ("iceberg_rest_uri", "http://rest.invalid:8181"),
            ("iceberg_rest_warehouse", "s3://fixture/rest"),
            ("iceberg_rest_mv_uri", "http://rest-mv.invalid:8181"),
            ("iceberg_rest_mv_warehouse", "s3://fixture/rest-mv"),
            ("iceberg_hms_uris", "thrift://hms.invalid:9083"),
            ("oss_endpoint", "http://minio.invalid:9000"),
            ("oss_ak", "fixture-key"),
            ("oss_sk", "fixture-secret"),
            ("oss_region", "us-east-1"),
            ("oss_path_style", "true"),
        ]
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect(),
        ..Default::default()
    };
    let endpoints = FixtureEndpoints::from_runner_config(&config).unwrap();
    let catalogs = FixtureCatalogs::prepare(
        BTreeSet::from([CatalogPurpose::Hms]),
        &endpoints,
        &config,
        "s3://fixture/prepared",
        &CatalogFacts::default(),
        &BTreeMap::new(),
        Some(temporary.path()),
    )
    .unwrap();
    let (overlay, _) = catalogs.launch_inputs();
    let [(RoleTarget::Fe, fe), (RoleTarget::AllBe, be)] = overlay.catalogs.as_slice() else {
        panic!("the generated HMS catalog must be installed on FE and every BE");
    };
    for root in [fe, be] {
        let properties = fs::read_to_string(root.join("catalog/ice_hms.properties")).unwrap();
        assert!(
            properties
                .lines()
                .any(|line| line == "iceberg.catalog.type=hive_metastore")
        );
        let extension =
            fs::read_to_string(root.join("novarocks/catalog-extensions/ice_hms.properties"))
                .unwrap();
        assert!(
            extension
                .lines()
                .any(|line| line == r"hms.warehouse=s3\://fixture/prepared/hms")
        );
    }
}
