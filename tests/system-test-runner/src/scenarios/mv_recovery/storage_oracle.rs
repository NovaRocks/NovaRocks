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

use super::{ManagedMvRestFixture, ScenarioContext, current_mv_storage_name, load_metadata};
use anyhow::{Context, Result, ensure};
use serde_json::Value;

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

pub(super) struct StorageRowOracle {
    environment: std::path::PathBuf,
    workspace: std::path::PathBuf,
}

impl StorageRowOracle {
    pub(super) fn new(fixture: &ManagedMvRestFixture) -> Result<Self> {
        let fixture = fixture.rest_fixture();
        Ok(Self {
            environment: fixture.runtime_env_file()?,
            workspace: fixture.workspace_root().to_owned(),
        })
    }

    #[cfg(unix)]
    fn read(
        &self,
        context: &ScenarioContext,
        storage: &CapturedStorage,
        snapshot: i64,
        rows: StorageRows<'_>,
        label: &str,
    ) -> Result<()> {
        use novarocks_test_support::{ManagedCommand, capture_command_until};
        use serde_json::json;
        use std::fs;
        use std::os::unix::fs::OpenOptionsExt;
        use std::path::Path;

        let dir = context.scenario_root().join("exact-mv-storage").join(label);
        fs::create_dir_all(&dir)?;
        let script = dir.join("read.scala");
        let table = format!("ice_rest_mv.ns.{}", storage.name);
        let receipt = format!(
            "MV_EXACT_STORAGE_ROWS_OK table={table} uuid={} snapshot={snapshot}",
            storage.uuid
        );
        let (projection, expected) = match rows {
            StorageRows::Projection {
                columns: [key, value],
                expected,
            } => {
                let bag = expected
                    .iter()
                    .map(|(key, value)| match value {
                        Some(value) => format!("({key}, Some({value}L))"),
                        None => format!("({key}, None)"),
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                (
                    format!(
                        r#"  val observed = rows.select("{key}", "{value}").collect().map {{ row =>
    require(!row.isNullAt(0), "unexpected NULL key in physical S")
    val value: Option[Long] = if (row.isNullAt(1)) None else Some(row.getLong(1))
    (row.getInt(0), value)
  }}.toList.sorted
  require(observed == List[(Int, Option[Long])]({bag}), s"Unexpected physical rows: $observed")"#
                    ),
                    serde_json::to_value(expected)?,
                )
            }
            StorageRows::RegionAggregate {
                count_column,
                expected,
            } => {
                let bag = expected
                    .iter()
                    .map(|(region, count, total)| {
                        let region = serde_json::to_string(region)?;
                        Ok(format!("({region}, {count}L, {total}L)"))
                    })
                    .collect::<Result<Vec<_>>>()?
                    .join(", ");
                (
                    format!(
                        r#"  val observed = rows.select("region", "{count_column}", "total").collect().map {{ row =>
    require(!row.isNullAt(0) && !row.isNullAt(1) && !row.isNullAt(2), "unexpected NULL in physical S")
    (row.getString(0), row.getLong(1), row.getLong(2))
  }}.toList.sorted
  require(observed == List[(String, Long, Long)]({bag}), s"Unexpected physical rows: $observed")"#
                    ),
                    serde_json::to_value(expected)?,
                )
            }
        };
        fs::write(
            &script,
            format!(
                r#"try {{
  import org.apache.iceberg.spark.Spark3Util
  val table = Spark3Util.loadIcebergTable(spark, "{table}")
  require(table.uuid().toString == "{uuid}" && table.currentSnapshot().snapshotId() == {snapshot}L,
    "Spark resolved a different S or current snapshot")
  val rows = spark.read.format("iceberg").option("snapshot-id", "{snapshot}").load("{table}")
{projection}
  println("{receipt}")
}} catch {{ case error: Throwable => error.printStackTrace(); System.exit(1) }}
"#,
                uuid = storage.uuid,
            ),
        )?;
        let program =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docker/iceberg-rest/spark-shell.sh");
        let mut command = ManagedCommand::new(&program);
        command
            .arg(&script)
            .env("NOVA_ENV_REST_ENV_FILE", &self.environment)
            .env("NOVAROCKS_WORKSPACE_ROOT", &self.workspace)
            .observe_group_exit_until(context.deadline());
        let log = |name| {
            fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(dir.join(name))
        };
        let out = capture_command_until(
            command,
            log("spark.stdout")?,
            log("spark.stderr")?,
            context.deadline(),
        )?;
        let received = String::from_utf8_lossy(&out.output.stdout)
            .lines()
            .filter(|line| line.trim() == receipt.as_str())
            .count();
        fs::write(
            dir.join("observation.json"),
            serde_json::to_vec_pretty(&json!({
                "table": table, "uuid": storage.uuid, "snapshot": snapshot, "expected": expected,
                "exit": out.output.status.code(), "timed_out": out.timed_out,
                "local_group_exited": out.group_exit_observed(), "failures": out.failures,
                "exact_receipts": received,
            }))?,
        )?;
        ensure!(
            out.output.status.success()
                && !out.timed_out
                && out.group_exit_observed()
                && out.failures.is_empty()
                && received == 1,
            "Spark did not prove the exact physical S rows; outputs at {}",
            dir.display()
        );
        out.release_diagnostics()?;
        Ok(())
    }

    #[cfg(not(unix))]
    fn read(
        &self,
        _: &ScenarioContext,
        _: &CapturedStorage,
        _: i64,
        _: StorageRows<'_>,
        _: &str,
    ) -> Result<()> {
        anyhow::bail!("independent Spark snapshot proof requires the Unix fixture runner")
    }
}
