// SPDX-License-Identifier: Apache-2.0

//! Consume the existing Spark-authored HMS input read-only. Its preparation
//! and cleanup remain with the owner of the exclusive namespace pair.
use std::{collections::BTreeMap, path::Path, sync::Mutex};

use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::preconfigured_catalog::RoleCatalogFixture;
use serde_json::Value;

use super::{
    connector::{ACCEPTANCE_WORKERS, require_three_backends, sql_endpoint},
    declarations::PREPARED_DATASET,
    mv_uea7::install_role_local_catalogs,
};
use crate::actors::sql::{SqlSession, integer_column};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnv, ScenarioFeatures,
    ScenarioLaunchConfig,
};

const INPUT: ScenarioEnv = ScenarioEnv::required_file(
    "NOVA_AWS_HMS_RECEIPT",
    "Exclusive Spark HMS fixture.py prepare receipt",
);
const URI: ScenarioEnv = ScenarioEnv::required_value(
    "NOVAROCKS_ICEBERG_HMS_URI",
    "Thrift address of the prepared HMS",
);
const WAREHOUSE: ScenarioEnv =
    ScenarioEnv::required_value("NOVAROCKS_ICEBERG_HMS_WAREHOUSE", "Prepared HMS warehouse");
const ENDPOINT: ScenarioEnv = ScenarioEnv::required_value("AWS_S3_ENDPOINT", "Prepared S3 target");
const ACCESS: ScenarioEnv =
    ScenarioEnv::required_value("AWS_S3_ACCESS_KEY_ID", "Local S3 test access key");
const SECRET: ScenarioEnv =
    ScenarioEnv::required_value("AWS_S3_SECRET_ACCESS_KEY", "Local S3 test secret");

#[derive(Default)]
pub(super) struct AwsHmsRead {
    namespace: Mutex<Option<(String, i64)>>,
}

fn text(input: ScenarioEnv) -> Result<String> {
    input
        .read()?
        .into_string()
        .map_err(|_| anyhow::anyhow!("HMS input is not UTF-8"))
}

impl Scenario for AwsHmsRead {
    fn name(&self) -> &'static str {
        "connector/aws-hms-read"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("iceberg.interop")
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&[INPUT, URI, WAREHOUSE, ENDPOINT, ACCESS, SECRET])
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let ready: Value = serde_json::from_slice(&std::fs::read(INPUT.read()?)?)?;
        let ns = ready["namespace"]
            .as_str()
            .context("missing HMS namespace")?;
        let uri = text(URI)?;
        let warehouse = text(WAREHOUSE)?;
        ensure!(
            ready["schema"] == "hms-case-input-prepared-v2"
                && ns.starts_with("iru7_")
                && ns.len() > 5
                && ns.len() + 4 <= 63
                && ns
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
                && ready["new_namespace"] == format!("{ns}_new")
                && ready["facts"]["prepared"] == ns
                && ready["hms_uri"] == uri
                && ready["warehouse"] == warehouse,
            "HMS fixture receipt mismatch"
        );
        let snapshot = ready["facts"]["first_append"]["snapshot_id"]
            .as_i64()
            .filter(|id| *id > 0)
            .context("missing first HMS append snapshot")?;
        let catalog = RoleCatalogFixture {
            name: "ice_hms".into(),
            properties: BTreeMap::from([
                ("connector.name".into(), "iceberg".into()),
                ("iceberg.catalog.type".into(), "hive_metastore".into()),
                ("hive.metastore.uri".into(), uri),
                ("fs.s3.enabled".into(), "true".into()),
                ("s3.endpoint".into(), text(ENDPOINT)?),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.path-style-access".into(), "true".into()),
            ]),
            extension: Some(BTreeMap::from([("hms.warehouse".into(), warehouse)])),
            trino_compatible: true,
        };
        let mut launch = ScenarioLaunchConfig::default();
        for env in [
            &mut launch.child_environment.fe,
            &mut launch.child_environment.be,
        ] {
            env.insert("AWS_ACCESS_KEY_ID".into(), text(ACCESS)?);
            env.insert("AWS_SECRET_ACCESS_KEY".into(), text(SECRET)?);
            env.insert("AWS_EC2_METADATA_DISABLED".into(), "true".into());
        }
        install_role_local_catalogs(root, &mut launch, &[catalog])?;
        *self.namespace.lock().unwrap() = Some((ns.to_owned(), snapshot));
        Ok(launch)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (user, port) = sql_endpoint(context);
        let mut sql = SqlSession::new(&user, port, context.deadline())?;
        let (ns, snapshot) = self
            .namespace
            .lock()
            .unwrap()
            .clone()
            .context("missing HMS input")?;
        for (suffix, ids) in [
            ("v1".to_string(), vec![1, 2, 3]),
            ("v2".into(), vec![2, 3]),
            ("v3".into(), vec![2, 3]),
            (format!("v2 FOR VERSION AS OF {snapshot}"), vec![1, 2, 3]),
        ] {
            let result =
                sql.execute(format!("SELECT id FROM ice_hms.{ns}.{suffix} ORDER BY id"))?;
            ensure!(
                integer_column(&result)? == ids,
                "HMS rows differ from the Spark input"
            );
        }
        Ok(())
    }
}
