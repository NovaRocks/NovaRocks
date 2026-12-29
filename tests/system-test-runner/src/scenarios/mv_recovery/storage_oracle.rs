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

use super::physical_table::{Cell, TableReader};
use super::{ManagedMvRestFixture, ScenarioContext, current_mv_storage_name, load_metadata};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

enum StorageRows<'a> {
    Projection {
        columns: [&'a str; 2],
        expected: &'a [(i32, Option<i64>)],
    },
    RegionAggregate {
        count_column: &'a str,
        expected: &'a [(&'a str, i64, i64)],
    },
}

pub(super) struct CapturedStorage {
    pub(super) name: String,
    uuid: String,
}

impl CapturedStorage {
    pub(super) fn capture(context: &ScenarioContext, rest: &str, view: &str) -> Result<Self> {
        let name = current_mv_storage_name(context, rest, "ns", view)?;
        let metadata = load_metadata(context, rest, "ns", &name)?;
        let uuid = metadata["table-uuid"]
            .as_str()
            .context("original S has no table UUID")?;
        ensure!(
            uuid.len() == 36
                && uuid
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() || byte == b'-'),
            "original S has an invalid table UUID"
        );
        Ok(Self {
            name,
            uuid: uuid.to_owned(),
        })
    }

    pub(super) fn load(&self, context: &ScenarioContext, rest: &str) -> Result<Value> {
        let metadata = load_metadata(context, rest, "ns", &self.name)?;
        self.require_identity(&metadata)?;
        Ok(metadata)
    }

    fn require_identity(&self, metadata: &Value) -> Result<()> {
        ensure!(
            metadata["table-uuid"].as_str() == Some(self.uuid.as_str()),
            "original S {} changed identity",
            self.name
        );
        Ok(())
    }

    pub(super) fn require_unpublished(
        &self,
        context: &mut ScenarioContext,
        metadata: &Value,
        label: &str,
    ) -> Result<()> {
        self.require_identity(metadata)?;
        ensure!(
            matches!(metadata["current-snapshot-id"], Value::Null)
                || metadata["current-snapshot-id"].as_i64() == Some(-1),
            "unpublished S {} has a Current snapshot",
            self.name
        );
        ensure!(
            metadata["refs"]["main"].is_null(),
            "unpublished S {} has a main ref",
            self.name
        );
        let directory = context.scenario_root().join("exact-mv-storage");
        std::fs::create_dir_all(&directory)?;
        std::fs::write(
            directory.join(format!("{label}.json")),
            serde_json::to_vec_pretty(metadata)?,
        )?;
        context.action("confirmed captured S has no Current snapshot or main ref");
        Ok(())
    }

    pub(super) fn assert_rows(
        &self,
        context: &mut ScenarioContext,
        reader: &StorageRowOracle,
        metadata: &Value,
        expected: &[(i32, i64)],
        columns: [&str; 2],
        label: &str,
    ) -> Result<()> {
        let expected = expected
            .iter()
            .map(|&(key, value)| (key, Some(value)))
            .collect::<Vec<_>>();
        self.assert_nullable_rows(context, reader, metadata, &expected, columns, label)
    }

    pub(super) fn assert_nullable_rows(
        &self,
        context: &mut ScenarioContext,
        reader: &StorageRowOracle,
        metadata: &Value,
        expected: &[(i32, Option<i64>)],
        columns: [&str; 2],
        label: &str,
    ) -> Result<()> {
        ensure!(
            matches!(columns, ["k1", "v2"] | ["k1", "total_v2"]),
            "unexpected physical fixture projection"
        );
        context.action(format!("read the exact physical S snapshot for {label}"));
        reader.read(
            context,
            self,
            self.published_snapshot(metadata)?,
            StorageRows::Projection { columns, expected },
            label,
        )
    }

    pub(super) fn assert_aggregate_rows(
        &self,
        context: &mut ScenarioContext,
        reader: &StorageRowOracle,
        metadata: &Value,
        count_column: &str,
        expected: &[(&str, i64, i64)],
        label: &str,
    ) -> Result<()> {
        ensure!(matches!(count_column, "n" | "orders"));
        context.action(format!("read the exact physical S snapshot for {label}"));
        reader.read(
            context,
            self,
            self.published_snapshot(metadata)?,
            StorageRows::RegionAggregate {
                count_column,
                expected,
            },
            label,
        )
    }

    fn published_snapshot(&self, metadata: &Value) -> Result<i64> {
        self.require_identity(metadata)?;
        let snapshot = metadata["current-snapshot-id"]
            .as_i64()
            .filter(|id| *id > 0)
            .context("captured S has no published main")?;
        ensure!(
            metadata["refs"]["main"]["snapshot-id"].as_i64() == Some(snapshot)
                && metadata["snapshots"].as_array().is_some_and(|snapshots| {
                    snapshots
                        .iter()
                        .any(|candidate| candidate["snapshot-id"].as_i64() == Some(snapshot))
                }),
            "captured S Current snapshot does not match its main ref and history"
        );
        Ok(snapshot)
    }
}

/// Compares the physical rows of a published S snapshot with a fixed bag.
pub(super) struct StorageRowOracle {
    tables: TableReader,
}

impl StorageRowOracle {
    pub(super) fn new(fixture: &ManagedMvRestFixture) -> Self {
        Self {
            tables: TableReader::new(fixture),
        }
    }

    fn read(
        &self,
        context: &ScenarioContext,
        storage: &CapturedStorage,
        snapshot: i64,
        rows: StorageRows<'_>,
        label: &str,
    ) -> Result<()> {
        let dir = context.scenario_root().join("exact-mv-storage").join(label);
        std::fs::create_dir_all(&dir)?;
        let table = self.tables.open(context, "ns", &storage.name)?;
        table.require_uuid(&storage.uuid)?;
        table.require_head(snapshot)?;
        let (columns, expected) = match rows {
            StorageRows::Projection { columns, expected } => (
                columns.to_vec(),
                expected
                    .iter()
                    .map(|&(key, value)| vec![Cell::Int(key), value.map_or(Cell::Null, Cell::Long)])
                    .collect::<Vec<_>>(),
            ),
            StorageRows::RegionAggregate {
                count_column,
                expected,
            } => (
                vec!["region", count_column, "total"],
                expected
                    .iter()
                    .map(|&(region, count, total)| {
                        vec![
                            Cell::text(region),
                            Cell::Long(count),
                            Cell::Decimal(38, 0, i128::from(total)),
                        ]
                    })
                    .collect(),
            ),
        };
        let observed = table.bag(snapshot, &columns)?;
        std::fs::write(
            dir.join("observation.json"),
            serde_json::to_vec_pretty(&json!({
                "table": storage.name, "uuid": storage.uuid, "snapshot": snapshot,
                "columns": columns, "expected": expected, "observed": observed,
            }))?,
        )?;
        ensure!(
            observed == expected,
            "physical S {} at {snapshot} does not hold the expected rows; see {}",
            storage.name,
            dir.display()
        );
        Ok(())
    }
}
