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

pub(crate) struct PreparedInput {
    pub receipt: HiveInput,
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
            receipt,
            env_file: None,
            target: BTreeMap::new(),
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
        if alias == "hive_named" {
            properties.insert(
                "hive.metastore.thrift.catalog-name".into(),
                self.receipt.catalogs[alias].catalog.clone(),
            );
        }
        properties
    }
    pub(crate) fn install(&self, dir: &Path) -> Result<()> {
        for alias in CATALOGS {
            let properties = self.properties(alias, Side::Reference);
            std::fs::write(
                dir.join(format!("{alias}.properties")),
                novarocks_cluster_harness::preconfigured_catalog::java_properties(&properties),
            )?;
        }
        Ok(())
    }
}

pub(crate) enum Side {
    Reference,
    Target,
}

#[cfg(test)]
pub(crate) mod tests;
