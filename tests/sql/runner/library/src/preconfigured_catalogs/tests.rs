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
    let config = RunnerConfig {
        values: [
            ("iceberg_rest_uri", "http://rest.invalid:8181"),
            ("iceberg_rest_warehouse", "s3://fixture/rest"),
            ("iceberg_rest_mv_uri", "http://rest-mv.invalid:8181"),
            ("iceberg_rest_mv_warehouse", "s3://fixture/rest-mv"),
            ("iceberg_hms_uris", "thrift://hms.invalid:9083"),
            ("iceberg_hms_warehouse", "s3://fixture/prepared/hms"),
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
        CatalogInputs {
            endpoints: Some(&endpoints),
            ..Default::default()
        },
        &config,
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

#[test]
fn mysql_catalogs_are_separate_from_rest_and_can_share_a_case() {
    let manifest = crate::SuiteManifest::parse(
        r#"
[case_conditions.mysql]
catalogs = ["mysql", "mysql_ro", "mysql_zero"]
[case_conditions.cross]
catalogs = ["mysql", "ice_rest"]
[case_conditions.ready]
catalogs = ["ice_tpch"]
[case_conditions.mv]
catalogs = ["ice_rest_mv"]
rest_isolation = "mv"
[case_conditions.isolated]
catalogs = ["mysql"]
rest_isolation = "mv"
"#,
    )
    .unwrap();
    let requirements = |case| manifest.requirements(Path::new("suite.toml"), case);
    let mysql = requirements("mysql");
    assert_eq!(
        mysql.catalogs(),
        &[
            CatalogPurpose::MySql,
            CatalogPurpose::MySqlRo,
            CatalogPurpose::MySqlZero
        ]
    );
    assert!(mysql.requires_mysql() && !mysql.requires_rest());
    for case in ["cross", "isolated"] {
        let mixed = requirements(case);
        assert!(mixed.requires_mysql() && mixed.requires_rest());
    }
    for case in ["default", "ready", "mv"] {
        let existing = requirements(case);
        assert!(!existing.requires_mysql() && existing.requires_rest());
        assert!(existing.mysql_versions().is_empty());
    }
}

#[test]
fn mysql_only_batch_installs_the_host_endpoint_in_both_roles_without_storage() {
    let mysql = crate::mysql::Catalogs {
        network: "private",
        properties: BTreeMap::from([(
            "mysql",
            BTreeMap::from([
                ("connector.name".into(), "mysql".into()),
                (
                    "connection-url".into(),
                    "jdbc:mysql://127.0.0.1:42893".into(),
                ),
                (
                    "connection-password".into(),
                    "test-credential-canary".into(),
                ),
            ]),
        )]),
    };
    let catalogs = FixtureCatalogs::prepare(
        BTreeSet::from([CatalogPurpose::MySql]),
        CatalogInputs {
            mysql: Some(&mysql),
            ..Default::default()
        },
        &RunnerConfig::default(),
        &CatalogFacts::default(),
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    let (overlay, _) = catalogs.launch_inputs();
    let [(RoleTarget::Fe, fe), (RoleTarget::AllBe, be)] = overlay.catalogs.as_slice() else {
        panic!("missing MySQL role catalog")
    };
    for path in [fe, be] {
        let text = fs::read_to_string(path.join("catalog/mysql.properties")).unwrap();
        assert!(text.contains("127.0.0.1") && text.contains("42893"));
    }
    assert!(
        !catalogs
            .evidence()
            .to_string()
            .contains("test-credential-canary")
    );
}

#[test]
fn paimon_only_requires_rest_for_a_mixed_join() {
    let m = crate::SuiteManifest::parse(
        r#"
[case_conditions.scan]
catalogs=["paimon"]
[case_conditions.cross]
catalogs=["paimon","ice_rest"]
"#,
    )
    .unwrap();
    assert!(
        !m.requirements(Path::new("suite.toml"), "scan")
            .requires_rest()
    );
    assert!(
        m.requirements(Path::new("suite.toml"), "cross")
            .requires_rest()
    );
    let p = Publication {
        digest: "receipt".into(),
        warehouse: "s3://bucket/warehouse".into(),
        endpoint: "http://localhost:9000".into(),
        region: "us-east-1".into(),
        access: "example-access".into(),
        secret: "example-secret".into(),
    };
    let catalogs = FixtureCatalogs::prepare(
        BTreeSet::from([CatalogPurpose::Paimon]),
        CatalogInputs {
            paimon: Some(&p),
            ..Default::default()
        },
        &RunnerConfig::default(),
        &CatalogFacts::default(),
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    let (roles, env) = catalogs.launch_inputs();
    assert_eq!(roles.catalogs.len(), 2);
    assert_eq!(env.fe["PAIMON_ACCESS"], env.be["PAIMON_ACCESS"]);
    assert!(!catalogs.evidence().to_string().contains("example-secret"));
}

#[test]
fn hive_roles_bind_host_endpoints_and_keep_credentials_out_of_catalogs() {
    let mut hive = crate::hive_input::tests::prepared();
    hive.target
        .insert("AWS_S3_SECRET_ACCESS_KEY".into(), "private-canary".into());
    let catalogs = FixtureCatalogs::prepare(
        BTreeSet::new(),
        CatalogInputs {
            hive: Some(&hive),
            ..Default::default()
        },
        &RunnerConfig::default(),
        &CatalogFacts::default(),
        &BTreeMap::new(),
        None,
    )
    .unwrap();
    let (overlay, env) = catalogs.launch_inputs();
    assert!(!format!("{hive:?}{env:?}").contains("private-canary"));
    assert!(!catalogs.evidence().to_string().contains("private-canary"));
    assert_eq!(env.fe, hive.target);
    assert_eq!(env.be, hive.target);
    let [(RoleTarget::Fe, fe), (RoleTarget::AllBe, be)] = overlay.catalogs.as_slice() else {
        panic!("expected both Hive roles")
    };
    for root in [fe, be] {
        for alias in crate::hive_input::CATALOGS {
            let contents =
                fs::read_to_string(root.join(format!("catalog/{alias}.properties"))).unwrap();
            assert!(contents.contains(r"hive.metastore.uri=thrift\://localhost\:28005"));
            assert!(contents.contains(r"s3.endpoint=http\://localhost\:28004"));
            assert_eq!(
                contents.contains("hive.metastore.thrift.catalog-name"),
                alias == "hive_named"
            );
            assert!(contents.contains("AWS_S3_SECRET_ACCESS_KEY"));
            assert!(!contents.contains("private-canary"));
        }
    }
}
