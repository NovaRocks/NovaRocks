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
use serde::Deserialize;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub(crate) const CATALOGS: [&str; 2] = ["hive", "hive_named"];

#[derive(Debug, Deserialize)]
pub(crate) struct PreparedInput {
    version: u32,
    pub run_id: String,
    pub schema: String,
    endpoints: Endpoints,
    catalogs: BTreeMap<String, Catalog>,
    objects: BTreeMap<String, Object>,
    #[serde(skip)]
    pub env_file: Option<PathBuf>,
}

#[derive(Debug, Deserialize)]
struct Endpoints {
    hms: String,
    s3: String,
    network: String,
    hms_host: String,
    s3_host: String,
}

#[derive(Debug, Deserialize)]
struct Catalog {
    catalog: String,
    schema: String,
    flat_orders: Storage,
    orders: Orders,
    refunds: Refunds,
}

#[derive(Debug, Deserialize)]
struct Storage {
    location: String,
}

#[derive(Debug, Deserialize)]
struct Orders {
    location: String,
    partitions: BTreeMap<String, Storage>,
}

#[derive(Debug, Deserialize)]
struct Refunds {
    metadata_location: String,
    table_uuid: String,
    snapshot_id: i64,
}

#[derive(Debug, Deserialize)]
struct Object {
    size: u64,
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
                ("NOVA_ENV_COMPOSE_NETWORK", &input.endpoints.network),
                ("NOVAROCKS_HIVE_CONTAINER_URI", &input.endpoints.hms),
                ("NOVAROCKS_ICEBERG_HMS_URI", &input.endpoints.hms_host),
                ("NOVAROCKS_SPARK_S3_ENDPOINT", &input.endpoints.s3),
                ("AWS_S3_ENDPOINT", &input.endpoints.s3_host),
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
        let input: Self =
            serde_json::from_slice(&std::fs::read(file).context("read ordinary Hive input")?)
                .context("decode ordinary Hive input")?;
        let id = uuid::Uuid::parse_str(&input.run_id)?.simple().to_string();
        ensure!(
            input.version == 1 && input.run_id == id && input.schema == format!("sales_{id}"),
            "invalid prepared Hive identity"
        );
        let endpoints = &input.endpoints;
        ensure!(
            [
                &endpoints.network,
                &endpoints.hms,
                &endpoints.hms_host,
                &endpoints.s3,
                &endpoints.s3_host
            ]
            .into_iter()
            .all(|entry| !entry.trim().is_empty()),
            "incomplete Hive service endpoints"
        );
        for alias in CATALOGS {
            let catalog = input
                .catalogs
                .get(alias)
                .with_context(|| format!("missing {alias} catalog"))?;
            let expected = if alias == "hive" {
                "hive".into()
            } else {
                format!("nrh_{id}")
            };
            ensure!(
                catalog.schema == input.schema && catalog.catalog == expected,
                "wrong HMS catalog or schema for {alias}"
            );
            let root = format!("s3a://warehouse/nr-hive/{id}/{alias}");
            ensure!(
                catalog.orders.location == format!("{root}/orders"),
                "wrong order table root"
            );
            for (storage, expected) in [
                (&catalog.flat_orders, format!("{root}/flat")),
                (
                    catalog
                        .orders
                        .partitions
                        .get("ds=2025-12-31")
                        .context("missing old partition")?,
                    format!("{root}/orders/old"),
                ),
                (
                    catalog
                        .orders
                        .partitions
                        .get("ds=2026-01-01")
                        .context("missing new partition")?,
                    format!("s3a://novarocks/nr-hive/{id}/{alias}/run-17"),
                ),
            ] {
                let prefix = format!("{}/", expected.replacen("s3a:", "s3:", 1));
                ensure!(
                    storage.location == expected
                        && input
                            .objects
                            .iter()
                            .any(|(key, object)| key.starts_with(&prefix) && object.size > 0),
                    "missing prepared data at {expected}"
                );
            }
            let refunds = &catalog.refunds;
            ensure!(
                refunds
                    .metadata_location
                    .starts_with(&format!("{root}/refunds/metadata/"))
                    && input
                        .objects
                        .get(&refunds.metadata_location.replacen("s3a:", "s3:", 1))
                        .is_some_and(|object| object.size > 0)
                    && uuid::Uuid::parse_str(&refunds.table_uuid).is_ok()
                    && refunds.snapshot_id > 0,
                "missing Iceberg metadata for {alias}"
            );
        }
        ensure!(
            input.catalogs["hive"].refunds.table_uuid
                != input.catalogs["hive_named"].refunds.table_uuid,
            "prepared refund tables share an Iceberg identity"
        );
        Ok(input)
    }

    pub(crate) fn table_locations(&self, alias: &str) -> [(&'static str, &str); 2] {
        let catalog = &self.catalogs[alias];
        [
            ("orders", &catalog.orders.location),
            ("flat_orders", &catalog.flat_orders.location),
        ]
    }

    pub(crate) fn bind_schema(&self, config: &mut crate::types::RunnerConfig) {
        config
            .values
            .insert("hive_schema".into(), self.schema.clone());
    }

    pub(crate) fn install(&self, dir: &Path) -> Result<()> {
        for alias in CATALOGS {
            let mut properties = BTreeMap::from([
                ("connector.name".into(), "hive".into()),
                ("hive.metastore.uri".into(), self.endpoints.hms.clone()),
                ("hive.security".into(), "read-only".into()),
                ("fs.s3.enabled".into(), "true".into()),
                ("s3.endpoint".into(), self.endpoints.s3.clone()),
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
                    self.catalogs[alias].catalog.clone(),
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
