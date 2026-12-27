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

use super::super::physical_table::{Cell, PhysicalTable, TableReader};
use super::*;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

#[derive(serde::Serialize)]
pub(super) struct Publication<'a> {
    pub(super) source_uuid: &'a str,
    pub(super) state: &'a str,
    pub(super) state_uuid: &'a str,
    pub(super) storage: &'a str,
    pub(super) result_uuid: &'a str,
    pub(super) source_from: i64,
    pub(super) source_to: i64,
    pub(super) state_from: i64,
    pub(super) state_to: i64,
    pub(super) result_from: i64,
    pub(super) result_to: i64,
}

/// The three physical tables of one publication, opened past NovaRocks.
pub(super) struct PhysicalPublication {
    pub(super) source: PhysicalTable,
    pub(super) state: PhysicalTable,
    pub(super) result: PhysicalTable,
}

impl Publication<'_> {
    /// Open the exact tables and require T and S to end in this publication.
    /// The source window is left to the caller, since some scenarios keep
    /// changing the source after the publication.
    pub(super) fn open(
        &self,
        context: &ScenarioContext,
        tables: &TableReader,
        source: &str,
    ) -> Result<PhysicalPublication> {
        ensure!(
            self.state
                .strip_prefix("__novarocks_mv_state_")
                .is_some_and(|suffix| suffix.len() == 32
                    && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()))
        );
        let source = tables.open(context, "ns", source)?;
        let state = tables.open(context, "ns", self.state)?;
        let result = tables.open(context, "ns", self.storage)?;
        source.require_uuid(self.source_uuid)?;
        state.require_uuid(self.state_uuid)?;
        result.require_uuid(self.result_uuid)?;
        state.require_window(self.state_to, self.state_from)?;
        result.require_window(self.result_to, self.result_from)?;
        Ok(PhysicalPublication {
            source,
            state,
            result,
        })
    }
}

/// `COUNT(DISTINCT operand)` by `k`, computed from the stored source rows.
pub(super) fn distinct_by_key(source: &PhysicalTable, snapshot: i64) -> Result<Vec<Vec<Cell>>> {
    let mut groups = BTreeMap::<Cell, BTreeSet<Cell>>::new();
    for row in source.rows(snapshot, &["k", "operand"])? {
        let [key, operand] = <[Cell; 2]>::try_from(row.cells)
            .map_err(|cells| anyhow::anyhow!("unexpected source row {cells:?}"))?;
        let values = groups.entry(key).or_default();
        if operand != Cell::Null {
            values.insert(operand);
        }
    }
    groups
        .into_iter()
        .map(|(key, values)| Ok(vec![key, Cell::Long(i64::try_from(values.len())?)]))
        .collect()
}

pub(super) fn long_rows<const N: usize>(rows: &[[i64; N]]) -> Vec<Vec<Cell>> {
    rows.iter()
        .map(|row| row.iter().copied().map(Cell::Long).collect())
        .collect()
}

pub(super) fn require_parent(metadata: &Value, snapshot: i64, parent: i64) -> Result<()> {
    ensure!(
        metadata["snapshots"]
            .as_array()
            .is_some_and(
                |snapshots| snapshots
                    .iter()
                    .any(
                        |candidate| candidate["snapshot-id"].as_i64() == Some(snapshot)
                            && candidate["parent-snapshot-id"].as_i64() == Some(parent)
                    )
            ),
        "snapshot {snapshot} does not descend directly from original {parent}"
    );
    Ok(())
}

pub(super) fn uuid(metadata: &Value) -> Result<&str> {
    let id = metadata["table-uuid"]
        .as_str()
        .context("the fixture table has no exact UUID")?;
    ensure!(
        id.len() == 36
            && id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
    );
    Ok(id)
}

/// The request paths under which the store serves these object locations.
pub(super) fn object_paths<'a>(
    locations: impl IntoIterator<Item = &'a String>,
) -> Result<BTreeSet<String>> {
    locations
        .into_iter()
        .map(|location| {
            let (_, object) = location
                .split_once("://")
                .context("manifest file path has no URI scheme")?;
            Ok(format!("/{object}"))
        })
        .collect()
}

/// The relay reports the HTTP path, while manifests hold the Iceberg object
/// location. This fixture writes only direct integral k partition components.
pub(super) fn integral_k_paths(paths: &BTreeSet<String>) -> BTreeSet<String> {
    paths
        .iter()
        .map(|path| {
            path.split('/')
                .map(|component| {
                    let value = component
                        .strip_prefix("k%3D")
                        .or_else(|| component.strip_prefix("k%3d"));
                    if let Some(value) = value.filter(|value| value.parse::<i64>().is_ok()) {
                        std::borrow::Cow::Owned(format!("k={value}"))
                    } else {
                        std::borrow::Cow::Borrowed(component)
                    }
                })
                .collect::<Vec<_>>()
                .join("/")
        })
        .collect()
}

/// Run one independent proof and retain its evidence or its failure.
pub(super) fn retain_proof<T>(
    context: &ScenarioContext,
    artifact_name: &str,
    prove: impl FnOnce() -> Result<(T, Value)>,
) -> Result<T> {
    let artifact = context.scenario_root().join(artifact_name);
    fs::create_dir(&artifact)?;
    let proof = prove();
    fs::write(
        artifact.join("physical-proof.json"),
        serde_json::to_vec_pretty(&json!({
            "observation": proof.as_ref().ok().map(|(_, evidence)| evidence),
            "observation_failure": proof.as_ref().err().map(|error| format!("{error:#}")),
        }))?,
    )?;
    let (result, _) = proof.with_context(|| {
        format!(
            "the independent physical proof failed: {}",
            artifact.display()
        )
    })?;
    Ok(result)
}
