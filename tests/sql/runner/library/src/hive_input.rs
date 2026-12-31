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
// Design: ADR-0477 (docs/adr/ADR-0477-share-prepared-hive-inputs-with-read-only-sql-suites.md)
use anyhow::{Context, Result, ensure};
pub(crate) use novarocks_cluster_harness::hive_input::CATALOGS;
use novarocks_cluster_harness::hive_input::HiveInput;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Debug)]
pub(crate) struct PreparedInput {
    pub receipt: HiveInput,
    pub env_file: Option<PathBuf>,
}

impl PreparedInput {
    pub(crate) fn bind(config: &crate::types::RunnerConfig, launch: bool) -> Result<Self> {
        let file = std::env::var_os("NOVA_HIVE_PREPARED_INPUT")
            .context("set NOVA_HIVE_PREPARED_INPUT to the Hive producer's ready.json")?;
        let mut input = Self::load(Path::new(&file))?;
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
            receipt,
            env_file: None,
        })
    }

    pub(crate) fn table_locations(&self, alias: &str) -> [(&'static str, &str); 2] {
        let catalog = &self.receipt.catalogs[alias];
        [
            ("orders", &catalog.orders.location),
            ("flat_orders", &catalog.flat_orders.location),
        ]
    }

    pub(crate) fn bind_schema(&self, config: &mut crate::types::RunnerConfig) {
        config
            .values
            .insert("hive_schema".into(), self.receipt.schema.clone());
    }

    pub(crate) fn install(&self, dir: &Path) -> Result<()> {
        for alias in CATALOGS {
            let mut properties = BTreeMap::from([
                ("connector.name".into(), "hive".into()),
                (
                    "hive.metastore.uri".into(),
                    self.receipt.endpoints.hms.clone(),
                ),
                ("hive.security".into(), "read-only".into()),
                ("fs.s3.enabled".into(), "true".into()),
                ("s3.endpoint".into(), self.receipt.endpoints.s3.clone()),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.path-style-access".into(), "true".into()),
                (
                    "s3.aws-access-key".into(),
                    "${ENV:NOVA_TRINO_S3_ACCESS_KEY}".into(),
                ),
                (
                    "s3.aws-secret-key".into(),
                    "${ENV:NOVA_TRINO_S3_SECRET_KEY}".into(),
                ),
            ]);
            if alias == "hive_named" {
                properties.insert(
                    "hive.metastore.thrift.catalog-name".into(),
                    self.receipt.catalogs[alias].catalog.clone(),
                );
            }
            std::fs::write(
                dir.join(format!("{alias}.properties")),
                novarocks_cluster_harness::preconfigured_catalog::java_properties(&properties),
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests;
