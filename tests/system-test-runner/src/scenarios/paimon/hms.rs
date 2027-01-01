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

//! Explicit comparison of two HMS catalogs and a Filesystem control over
//! the same independent Spark-written table. The runner never mutates HMS.
use super::*;
use sha2::{Digest, Sha256};

const MANIFEST: ScenarioEnv = ScenarioEnv::required_file(
    "NOVAROCKS_PAIMON_HMS_MANIFEST",
    "private Paimon HMS publication",
);
const ENDPOINT: ScenarioEnv =
    ScenarioEnv::required_value("AWS_S3_ENDPOINT", "approved Paimon fixture endpoint");
const INPUTS: [ScenarioEnv; 4] = [
    MANIFEST,
    ENDPOINT,
    PAIMON_S3_ACCESS_KEY,
    PAIMON_S3_SECRET_KEY,
];

struct Inputs {
    warehouse: String,
    endpoint: String,
    uri: String,
    digest: String,
}

fn load() -> Result<Inputs> {
    let path = PathBuf::from(MANIFEST.read()?);
    let dir = path.parent().context("manifest directory")?;
    let raw = fs::read(&path)?;
    let digest = format!("{:x}", Sha256::digest(&raw));
    ensure!(
        fs::read_to_string(dir.join("READY"))?.trim() == digest
            && !dir.join("redirect.json").exists(),
        "HMS publication changed"
    );
    let v: Value = serde_json::from_slice(&raw)?;
    let root = required_string(&v, "root")?;
    let endpoint = read_paimon_credential(ENDPOINT)?;
    ensure!(
        v["binding"]["endpoint"] == endpoint && v["version"] == "4.0.1",
        "different HMS or storage deployment"
    );
    ensure!(root.starts_with("s3://novarocks/fixtures/paimon-read/")&&root.split('/').skip(3).all(|p|!p.is_empty()&&p.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'-')),"invalid HMS prefix");
    let warehouse = format!("{root}/allowed");
    for (name, key, rows) in [
        ("hive", "default", vec![11]),
        ("eu", "imports", vec![21, 22]),
    ] {
        let t = &v["tables"][name];
        ensure!(
            t["catalog"] == name
                && t["location"] == format!("{warehouse}/{key}/sales.db/orders")
                && v["rows"][format!("allowed/{key}")] == serde_json::json!(rows),
            "missing HMS registration or independent row evidence"
        );
    }
    ensure!(
        v["snapshots"]["allowed/imports"]["id"]
            .as_i64()
            .is_some_and(|n| n > 0)
            && v["snapshots"]["allowed/imports"] == v["snapshots"]["allowed/replacement"],
        "invalid replacement snapshot"
    );
    ensure!(
        v["inventory"]
            == format!(
                "{:x}",
                Sha256::digest(fs::read(dir.join("inventory.json"))?)
            ),
        "HMS object receipt changed"
    );
    let port = v["port"]
        .as_u64()
        .filter(|n| (1..=65535).contains(n))
        .context("HMS loopback port")?;
    Ok(Inputs {
        warehouse,
        endpoint,
        uri: format!("thrift://127.0.0.1:{port}"),
        digest,
    })
}

pub(super) struct Metastore;
impl Scenario for Metastore {
    fn name(&self) -> &'static str {
        "connector/paimon-hms"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("paimon")
    }
    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(super::super::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PublishedDataset)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&INPUTS)
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let input = load()?;
        let mut launch = connector_launch_config();
        let access = read_paimon_credential(PAIMON_S3_ACCESS_KEY)?;
        let secret = read_paimon_credential(PAIMON_S3_SECRET_KEY)?;
        ensure!(
            !access.is_empty() && !secret.is_empty(),
            "empty HMS fixture credentials"
        );
        for env in [
            &mut launch.child_environment.fe,
            &mut launch.child_environment.be,
        ] {
            env.insert(ACCESS_KEY_ENV.to_owned(), access.clone());
            env.insert(SECRET_KEY_ENV.to_owned(), secret.clone());
        }
        let mut catalogs = Vec::new();
        for (name, ns) in [
            ("hms_default", None),
            ("hms_named", Some("eu")),
            ("hms_unknown", Some("not_registered")),
        ] {
            let mut catalog = dormant_paimon_catalog(
                name,
                &input.warehouse,
                &input.endpoint,
                "us-east-1",
                ACCESS_KEY_ENV,
                SECRET_KEY_ENV,
            );
            catalog
                .properties
                .insert("paimon.catalog.type".into(), "hive".into());
            catalog
                .properties
                .insert("hive.metastore.uri".into(), input.uri.clone());
            if let Some(ns) = ns {
                catalog
                    .properties
                    .insert("hive.metastore.thrift.catalog-name".into(), ns.into());
            }
            catalogs.push(catalog);
        }
        catalogs.push(dormant_paimon_catalog(
            "file_control",
            &format!("{}/imports", input.warehouse),
            &input.endpoint,
            "us-east-1",
            ACCESS_KEY_ENV,
            SECRET_KEY_ENV,
        ));
        for (target, role) in [(RoleTarget::Fe, "fe"), (RoleTarget::AllBe, "be")] {
            PreparedRoleCatalogDirectory::prepare(
                &root.join(format!("paimon-hms-{role}")),
                &catalogs,
            )?
            .apply_to_overlay(&mut launch.config_overlay, target);
        }
        Ok(launch)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let publication = load()?;
        let baseline = resource_baseline(context)?;
        let mut control = connect(context, "Paimon HMS comparison")?;
        for (catalog, expected) in [
            ("hms_default", vec![11]),
            ("hms_named", vec![21, 22]),
            ("file_control", vec![21, 22]),
        ] {
            let rows = control
                .execute(format!(
                    "SELECT order_id FROM {catalog}.sales.orders WHERE dt='one' ORDER BY order_id"
                ))
                .and_then(paimon_integer_rows)?;
            ensure!(rows == expected, "HMS namespace or location changed");
        }
        for (name, expected) in [
            (
                "hms_unknown.sales.orders",
                &["not found", "not registered", "does not exist", "metastore"][..],
            ),
            (
                "hms_named.sales.outside",
                &["denied", "outside", "authorized", "permission"][..],
            ),
            ("hms_named.sales.missing", &["no schema", "corrupt"][..]),
        ] {
            expect_error_any(
                control.execute(format!("SELECT * FROM {name}")),
                expected,
                "Paimon HMS must not fall back",
            )?;
        }
        ensure!(
            load()?.digest == publication.digest,
            "HMS publication changed during the query"
        );
        await_resource_convergence(context, &baseline, "Paimon HMS comparison")
    }
}
