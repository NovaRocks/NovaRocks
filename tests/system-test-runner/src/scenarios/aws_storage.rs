// SPDX-License-Identifier: Apache-2.0

use std::{collections::BTreeMap, path::Path, sync::Mutex, time::Instant};

use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    aws_emulator::{AwsEmulator, RESULT_ENV},
    isolated_iceberg_rest::{LocalWarehouseRestFixture, LoopbackS3RestStorage},
    loopback_s3::{LoopbackS3Config, LoopbackS3Fixture},
    preconfigured_catalog::RoleCatalogFixture,
};

use super::{
    connector::{
        ACCEPTANCE_WORKERS, create_static_catalog_table_and_data, require_three_backends,
        sql_endpoint,
    },
    declarations::DOCKER_ENVIRONMENT,
    mv_uea7::install_role_local_catalogs,
};
use crate::actors::sql::{SqlSession, integer_column};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioEnv, ScenarioEnvRequirement,
    ScenarioFeatures, ScenarioFixture, ScenarioLaunchConfig,
};

const KEYS: [&str; 5] = [
    "rest-fixture",
    "coordinator",
    "worker-a",
    "worker-b",
    "worker-c",
];

#[derive(Default)]
pub(super) struct AwsStorageIdentity {
    fixtures: Mutex<Option<(LocalWarehouseRestFixture, LoopbackS3Fixture)>>,
}

impl Scenario for AwsStorageIdentity {
    fn name(&self) -> &'static str {
        "connector/aws-storage-identity"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("object-storage")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_environment(&[ScenarioEnv::new(
                RESULT_ENV,
                "file-content",
                ScenarioEnvRequirement::Optional,
                "AWS Emulator local image receipt for independent service probes",
            )])
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        if let Some(receipt) = std::env::var_os(RESULT_ENV) {
            let emulator = AwsEmulator::start(
                root,
                Path::new(&receipt),
                deadline.saturating_duration_since(Instant::now()),
            )?;
            emulator.finish()?;
        }
        let storage = LoopbackS3Fixture::start(LoopbackS3Config::for_access_key(KEYS[0]))?;
        storage.allow_test_principals(&KEYS);
        let rest = LocalWarehouseRestFixture::start_loopback_s3(
            root,
            "aws-identity",
            deadline,
            LoopbackS3RestStorage {
                warehouse_uri: "s3://identity/warehouse",
                endpoint: storage.endpoint(),
                access_key_id: KEYS[0],
                secret_access_key: "fixture-secret",
            },
        )?;
        let catalog = RoleCatalogFixture {
            name: "lake".into(),
            properties: BTreeMap::from([
                ("connector.name".into(), "iceberg".into()),
                ("iceberg.catalog.type".into(), "rest".into()),
                ("iceberg.rest-catalog.uri".into(), rest.uri().into()),
                (
                    "iceberg.rest-catalog.warehouse".into(),
                    rest.warehouse_uri().into(),
                ),
                ("fs.s3.enabled".into(), "true".into()),
                ("s3.endpoint".into(), storage.endpoint().into()),
                ("s3.path-style-access".into(), "true".into()),
            ]),
            extension: None,
            trino_compatible: true,
        };
        let mut launch = ScenarioLaunchConfig::default();
        install_role_local_catalogs(root, &mut launch, &[catalog])?;
        let env = &mut launch.child_environment;
        env.fe.insert("AWS_ACCESS_KEY_ID".into(), KEYS[1].into());
        for role in [&mut env.fe, &mut env.be] {
            role.insert("AWS_SECRET_ACCESS_KEY".into(), "fixture-secret".into());
            role.insert("AWS_REGION".into(), "eu-west-1".into());
            role.insert("AWS_EC2_METADATA_DISABLED".into(), "true".into());
        }
        for (index, key) in KEYS[2..].iter().enumerate() {
            env.be_by_index
                .entry(index)
                .or_default()
                .insert("AWS_ACCESS_KEY_ID".into(), (*key).into());
        }
        *self.fixtures.lock().unwrap() = Some((rest, storage));
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (user, port) = sql_endpoint(context);
        let mut sql = SqlSession::new(&user, port, context.deadline())?;
        let fixtures = self.fixtures.lock().unwrap();
        let (_, storage) = fixtures.as_ref().context("missing AWS fixture")?;
        context.action("write distinct Iceberg files with role-local environment credentials");
        create_static_catalog_table_and_data(
            &mut sql,
            "lake",
            "orders",
            "items",
            ["1, 100000", "100001, 200000", "200001, 300000"],
        )?;
        let query = "SELECT sum(v) FROM lake.orders.items";
        ensure!(
            integer_column(&sql.execute(query)?)? == [45_000_150_000],
            "unexpected sum"
        );
        let log = storage.request_log();
        ensure!(
            log.iter()
                .any(|r| r.credential_key_id.as_deref() == Some(KEYS[1]) && r.status < 300),
            "no coordinator storage access"
        );
        for key in &KEYS[2..] {
            ensure!(
                log.iter().any(|r| r.method == "GET"
                    && r.path.ends_with(".parquet")
                    && r.credential_key_id.as_deref() == Some(*key)
                    && r.status < 300),
                "missing worker data read for {key}"
            );
        }
        context.action("deny one proven worker principal on a fresh table");
        create_static_catalog_table_and_data(
            &mut sql,
            "lake",
            "other",
            "items",
            ["1, 100000", "100001, 200000", "200001, 300000"],
        )?;
        storage.allow_test_principals(&KEYS[..4]);
        let denied = sql.execute("SELECT sum(v) FROM lake.other.items");
        storage.allow_test_principals(&KEYS);
        ensure!(
            denied.is_err()
                && storage
                    .request_log()
                    .iter()
                    .any(|r| r.status == 403 && r.credential_key_id.as_deref() == Some(KEYS[4])),
            "expected the selected worker denial"
        );
        ensure!(
            integer_column(&sql.execute("SELECT sum(v) FROM lake.other.items")?)?
                == [45_000_150_000]
        );
        for schema in ["orders", "other"] {
            sql.execute(format!("DROP TABLE lake.{schema}.items"))?;
            sql.execute(format!("DROP SCHEMA lake.{schema}"))?;
        }
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        if let Some((mut rest, _storage)) = self.fixtures.lock().unwrap().take() {
            rest.shutdown()?;
        }
        Ok(())
    }
}
