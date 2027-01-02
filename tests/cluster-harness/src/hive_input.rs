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

pub const CATALOGS: [&str; 2] = ["hive", "hive_named"];

#[derive(Debug, Deserialize)]
pub struct HiveInput {
    version: u32,
    pub run_id: String,
    pub schema: String,
    pub endpoints: Endpoints,
    pub catalogs: BTreeMap<String, Catalog>,
    objects: BTreeMap<String, Object>,
}

#[derive(Debug, Deserialize)]
pub struct Endpoints {
    pub hms: String,
    pub s3: String,
    pub network: String,
    pub hms_host: String,
    pub s3_host: String,
}

#[derive(Debug, Deserialize)]
pub struct Catalog {
    pub catalog: String,
    schema: String,
    pub flat_orders: Storage,
    pub scalar_orders: Storage,
    pub projected_orders: Storage,
    pub orders: Orders,
    pub refunds: Refunds,
}

#[derive(Debug, Deserialize)]
pub struct Storage {
    pub location: String,
}

#[derive(Debug, Deserialize)]
pub struct Orders {
    pub location: String,
    pub partitions: BTreeMap<String, Storage>,
}

#[derive(Debug, Deserialize)]
pub struct Refunds {
    pub metadata_location: String,
    pub table_uuid: String,
    pub snapshot_id: i64,
}

#[derive(Debug, Deserialize)]
struct Object {
    size: u64,
}

impl HiveInput {
    /// Both readers require the producer's identity, physical inventory and
    /// independent refund pointers before opening either catalog.
    pub fn validate(&self) -> Result<()> {
        let input = self;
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
            let projected = format!("{root}/projected");
            let prefix = format!(
                "{}/cn/03/2024/02/29/a/",
                projected.replacen("s3a:", "s3:", 1)
            );
            ensure!(
                catalog.projected_orders.location == projected
                    && input
                        .objects
                        .iter()
                        .any(|(key, object)| key.starts_with(&prefix) && object.size > 0),
                "missing projected leap-day data for {alias}"
            );
            for (storage, expected) in [
                (&catalog.flat_orders, format!("{root}/flat")),
                (&catalog.scalar_orders, format!("{root}/scalar")),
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
        Ok(())
    }
}
