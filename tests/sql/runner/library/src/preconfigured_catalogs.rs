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

use crate::config::FixtureEndpoints;
use crate::namespace_guard::{Catalog, CatalogFacts};
use crate::session::TrinoCaseSession;
use crate::types::{ConnectionConfig, RunnerConfig, SqlExecutionFailure};
use anyhow::{Context, Result, bail};
use novarocks_cluster_harness::preconfigured_catalog::{
    PreconfiguredCatalog, PreconfiguredCatalogSnapshot,
};
use novarocks_test_trino_client::StatementFailure;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
pub enum CatalogPurpose {
    #[serde(rename = "ice_hadoop")]
    Hadoop,
    #[serde(rename = "ice_rest")]
    Rest,
}

impl CatalogPurpose {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Hadoop => "ice_hadoop",
            Self::Rest => "ice_rest",
        }
    }
}

/// Holds the frozen catalog file until the launched FE and fixture have exited.
pub(crate) struct FixtureCatalogs {
    _source_dir: tempfile::TempDir,
    pub snapshot: PreconfiguredCatalogSnapshot,
    catalogs: Vec<CatalogPurpose>,
    bindings: serde_json::Value,
}

impl FixtureCatalogs {
    pub fn prepare(
        purposes: BTreeSet<CatalogPurpose>,
        endpoints: &FixtureEndpoints,
        config: &RunnerConfig,
        scratch_root: &str,
        facts: &CatalogFacts,
    ) -> Result<Option<Self>> {
        if purposes.is_empty() {
            return Ok(None);
        }
        let field = |key: &str| {
            config
                .values
                .get(key)
                .cloned()
                .with_context(|| format!("missing projected fixture setting {key}"))
        };
        let credentials = endpoints.catalog_credentials()?;
        let mut entries = Vec::with_capacity(purposes.len());
        let mut bindings = serde_json::Map::new();
        for purpose in &purposes {
            let (kind, warehouse, origin) = match purpose {
                CatalogPurpose::Hadoop => ("hadoop", format!("{scratch_root}/hadoop"), None),
                CatalogPurpose::Rest => (
                    "rest",
                    field("iceberg_rest_warehouse")?,
                    Some(field("iceberg_rest_uri")?),
                ),
            };
            let mut properties = BTreeMap::from([
                ("type".into(), "iceberg".into()),
                ("iceberg.catalog.type".into(), kind.into()),
                ("iceberg.catalog.warehouse".into(), warehouse.clone()),
                ("aws.s3.endpoint".into(), field("oss_endpoint")?),
                (
                    "aws.s3.enable_path_style_access".into(),
                    field("oss_path_style")?,
                ),
            ]);
            let physical = if let Some(origin) = &origin {
                properties.insert("iceberg.catalog.uri".into(), origin.clone());
                Catalog::Rest(origin.trim_end_matches('/').to_owned())
            } else {
                Catalog::Hadoop(warehouse.clone())
            };
            let name = purpose.name();
            entries.push(PreconfiguredCatalog::new(
                name,
                "iceberg",
                properties,
                credentials.clone(),
            )?);
            facts.bind_preconfigured(name, physical)?;
            bindings.insert(
                name.into(),
                serde_json::json!({"kind":kind,"warehouse":warehouse,"rest_uri":origin}),
            );
        }
        let source_dir = tempfile::tempdir().context("create private fixture catalog directory")?;
        let snapshot = PreconfiguredCatalogSnapshot::prepare(
            &source_dir.path().join("catalogs.toml"),
            &entries,
        )?;
        Ok(Some(Self {
            _source_dir: source_dir,
            snapshot,
            catalogs: purposes.into_iter().collect(),
            bindings: bindings.into(),
        }))
    }

    pub fn evidence(&self) -> serde_json::Value {
        serde_json::json!({"snapshot_sha256":self.snapshot.sha256(),"bindings":self.bindings})
    }

    pub fn require_serving(&self, conn: &ConnectionConfig, deadline: Instant) -> Result<()> {
        let mut session = TrinoCaseSession::new_with_deadline(conn, Some(deadline))?;
        for purpose in &self.catalogs {
            let name = purpose.name();
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    bail!("fixture catalog {name} did not become ready before the run deadline");
                }
                let sql = format!("USE {name}.information_schema");
                let result = session.execute_query(remaining.as_secs().max(1), &sql, None);
                if result.summary().0 {
                    break;
                }
                if !result.final_failures().iter().any(|failure| {
                    matches!(
                        failure,
                        SqlExecutionFailure::Client(StatementFailure::Trino(error))
                            if error.error_name == "SERVER_STARTING_UP"
                    )
                }) {
                    let (_, _, message) = result.into_summary();
                    bail!("fixture catalog {name} readiness failed: {message}");
                }
                std::thread::sleep(
                    deadline
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(250)),
                );
            }
        }
        session.finish()
    }
}
