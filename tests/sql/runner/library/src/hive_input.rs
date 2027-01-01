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

//! A prepared ordinary Hive input has no mutable case database or cleanup authority.
// Design: ADR-0480 (docs/adr/ADR-0480-share-prepared-hive-inputs-with-read-only-sql-suites.md)
use anyhow::{Context, Result, ensure};
pub(crate) use novarocks_cluster_harness::hive_input::CATALOGS;
use novarocks_cluster_harness::hive_input::HiveInput;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Mixed {
    Direct,
    Both,
}

pub(crate) const PAIRS: [(&str, &str); 2] = [("hive", "iceberg"), ("hive_named", "iceberg_named")];

pub(crate) fn aliases(mode: Option<Mixed>) -> impl Iterator<Item = &'static str> {
    PAIRS
        .into_iter()
        .flat_map(move |(hive, iceberg)| std::iter::once(hive).chain(mode.map(|_| iceberg)))
}

#[derive(Clone)]
pub(crate) struct PreparedInput {
    pub receipt: std::sync::Arc<HiveInput>,
    pub mixed: Option<Mixed>,
    pub env_file: Option<PathBuf>,
    pub target: BTreeMap<String, String>,
}

impl std::fmt::Debug for PreparedInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedInput")
            .field("run_id", &self.receipt.run_id)
            .finish_non_exhaustive()
    }
}
impl PreparedInput {
    pub(crate) fn bind(
        config: &crate::types::RunnerConfig,
        launch: bool,
        target: bool,
    ) -> Result<Self> {
        let file = std::env::var_os("NOVA_HIVE_PREPARED_INPUT")
            .context("set NOVA_HIVE_PREPARED_INPUT to the Hive producer's ready.json")?;
        let mut input = Self::load(Path::new(&file))?;
        if target {
            for (key, expected) in [
                (
                    "NOVAROCKS_ICEBERG_HMS_URI",
                    &input.receipt.endpoints.hms_host,
                ),
                ("AWS_S3_ENDPOINT", &input.receipt.endpoints.s3_host),
            ] {
                ensure!(
                    std::env::var(key).as_ref() == Ok(expected),
                    "Hive input does not match {key}"
                );
            }
            for key in ["AWS_S3_ACCESS_KEY_ID", "AWS_S3_SECRET_ACCESS_KEY"] {
                let value = std::env::var(key)
                    .ok()
                    .filter(|v| !v.is_empty())
                    .with_context(|| format!("Missing Hive role input {key}"))?;
                input.target.insert(key.into(), value);
            }
        }
        if launch {
            let env_file = config.hive_reference_env()?;
            let deployment = std::env::var_os("NOVA_ENV_REST_ENV_FILE")
                .context("source the shared MinIO environment before starting Hive")?;
            ensure!(
                env_file.canonicalize()? == Path::new(&deployment).canonicalize()?,
                "Hive and reference configurations select different fixture environments"
            );
            input.env_file = Some(env_file);
            for (key, expected) in [
                ("NOVA_ENV_COMPOSE_NETWORK", &input.receipt.endpoints.network),
                ("NOVAROCKS_HIVE_CONTAINER_URI", &input.receipt.endpoints.hms),
                (
                    "NOVAROCKS_ICEBERG_HMS_URI",
                    &input.receipt.endpoints.hms_host,
                ),
                ("NOVAROCKS_SPARK_S3_ENDPOINT", &input.receipt.endpoints.s3),
                ("AWS_S3_ENDPOINT", &input.receipt.endpoints.s3_host),
            ] {
                ensure!(
                    std::env::var(key).as_ref() == Ok(expected),
                    "Hive input does not match {key}"
                );
            }
        }
        Ok(input)
    }

    fn load(file: &Path) -> Result<Self> {
        let receipt: HiveInput =
            serde_json::from_slice(&std::fs::read(file).context("read ordinary Hive input")?)
                .context("decode ordinary Hive input")?;
        receipt.validate()?;
        Ok(Self {
            receipt: std::sync::Arc::new(receipt),
            mixed: None,
            env_file: None,
            target: BTreeMap::new(),
        })
    }

    pub(crate) fn for_batch(&self, mixed: Option<Mixed>) -> Self {
        Self {
            mixed,
            ..self.clone()
        }
    }

    pub(crate) fn pair(&self, name: &str) -> (&'static str, &'static str) {
        PAIRS
            .into_iter()
            .find(|(hive, ice)| name == *hive || (self.mixed.is_some() && name == *ice))
            .expect("installed Hive pair")
    }

    pub(crate) fn table_locations(&self, alias: &str) -> [(&'static str, &str); 4] {
        let catalog = &self.receipt.catalogs[alias];
        [
            ("orders", &catalog.orders.location),
            ("flat_orders", &catalog.flat_orders.location),
            ("scalar_orders", &catalog.scalar_orders.location),
            ("projected_orders", &catalog.projected_orders.location),
        ]
    }

    pub(crate) fn bind_schema(&self, config: &mut crate::types::RunnerConfig) {
        config
            .values
            .insert("hive_schema".into(), self.receipt.schema.clone());
    }

    pub(crate) fn properties(&self, alias: &str, side: Side) -> BTreeMap<String, String> {
        let endpoints = &self.receipt.endpoints;
        let (hms, s3, access, secret) = match side {
            Side::Reference => (
                &endpoints.hms,
                &endpoints.s3,
                "NOVA_TRINO_S3_ACCESS_KEY",
                "NOVA_TRINO_S3_SECRET_KEY",
            ),
            Side::Target => (
                &endpoints.hms_host,
                &endpoints.s3_host,
                "AWS_S3_ACCESS_KEY_ID",
                "AWS_S3_SECRET_ACCESS_KEY",
            ),
        };
        let mut properties = BTreeMap::from([
            ("connector.name".into(), "hive".into()),
            ("hive.metastore.uri".into(), hms.clone()),
            ("hive.security".into(), "read-only".into()),
            ("fs.s3.enabled".into(), "true".into()),
            ("s3.endpoint".into(), s3.clone()),
            ("s3.region".into(), "us-east-1".into()),
            ("s3.path-style-access".into(), "true".into()),
            ("s3.aws-access-key".into(), format!("${{ENV:{access}}}")),
            ("s3.aws-secret-key".into(), format!("${{ENV:{secret}}}")),
        ]);
        let (hive, iceberg) = self.pair(alias);
        if alias == hive {
            properties.insert("hive.parquet.time-zone".into(), "UTC".into());
        }
        if alias == iceberg {
            properties.insert("connector.name".into(), "iceberg".into());
            properties.remove("hive.security");
            properties.insert("iceberg.catalog.type".into(), "hive_metastore".into());
            properties.insert("iceberg.security".into(), "READ_ONLY".into());
            if self.mixed == Some(Mixed::Both) {
                properties.insert("iceberg.hive-catalog-name".into(), hive.into());
            }
        } else if self.mixed == Some(Mixed::Both) {
            properties.insert("hive.iceberg-catalog-name".into(), iceberg.into());
        }
        if hive == "hive_named" {
            properties.insert(
                "hive.metastore.thrift.catalog-name".into(),
                self.receipt.catalogs[hive].catalog.clone(),
            );
        }
        properties
    }
    /// Check both directions before the first case on either endpoint. The
    /// producer read the UUID and snapshot from the pointed-to metadata file.
    pub(crate) fn check_pairs(
        &self,
        client: &novarocks_test_trino_client::TrinoClient,
        side: Side,
    ) -> Result<()> {
        use novarocks_test_trino_client::{ClientSession, StatementFailure, TrinoValue};
        use std::time::{Duration, Instant};
        let Some(mode) = self.mixed else {
            return Ok(());
        };
        let schema = &self.receipt.schema;
        let execute = |sql: &str| {
            client.execute(
                &mut ClientSession::new("UTC"),
                sql,
                Instant::now() + Duration::from_secs(30),
            )
        };
        for (hive, iceberg) in PAIRS {
            let refunds = &self.receipt.catalogs[hive].refunds;
            let snapshot = |alias: &str| -> Result<()> {
                let sql =
                    format!(r#"SELECT snapshot_id FROM {alias}.{schema}."refunds$snapshots""#);
                let result = execute(&sql)?;
                ensure!(
                    result.rows == [vec![TrinoValue::Integer(refunds.snapshot_id)]],
                    "unexpected snapshot for {alias}.refunds"
                );
                Ok(())
            };
            snapshot(iceberg)?;
            let sql = format!("SELECT count(*) FROM {iceberg}.{schema}.flat_orders");
            match mode {
                Mixed::Direct => {
                    let expected = match side {
                        Side::Target => "NOT_SUPPORTED",
                        Side::Reference => "UNSUPPORTED_TABLE_TYPE",
                    };
                    for query in [sql, format!("SELECT count(*) FROM {hive}.{schema}.refunds")] {
                        ensure!(
                            matches!(execute(&query),Err(StatementFailure::Trino(error)) if error.error_name==expected),
                            "unexpected cross-format access for {hive} and {iceberg}"
                        );
                    }
                }
                Mixed::Both => {
                    snapshot(hive)?;
                    let count = if hive == "hive" { 3 } else { 2 };
                    ensure!(
                        execute(&sql)?.rows == [vec![TrinoValue::Integer(count)]],
                        "unexpected reverse target for {iceberg}"
                    );
                }
            }
            println!(
                "hive_pair side={} mode={mode:?} hive={hive} iceberg={iceberg} uuid={} snapshot={}",
                match side {
                    Side::Target => "novarocks",
                    Side::Reference => "trino",
                },
                refunds.table_uuid,
                refunds.snapshot_id
            );
        }
        Ok(())
    }

    pub(crate) fn install(&self, dir: &Path) -> Result<()> {
        for alias in aliases(self.mixed) {
            let properties = self.properties(alias, Side::Reference);
            std::fs::write(
                dir.join(format!("{alias}.properties")),
                novarocks_cluster_harness::preconfigured_catalog::java_properties(&properties),
            )?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Side {
    Reference,
    Target,
}

#[cfg(test)]
pub(crate) mod tests;
