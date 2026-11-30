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

use super::{ManagedMvRestFixture, ScenarioContext};
use anyhow::Result;
use std::path::Path;

pub(in crate::scenarios::mv_recovery) struct CompactionOracle<'a> {
    pub state: &'a str,
    pub result: &'a str,
    pub old_state: i64,
    pub compacted_state: i64,
    pub applied_state: i64,
    pub result_snapshot: i64,
    pub count_column: &'a str,
    pub east_count: i64,
    pub east_total: i64,
    pub west_count: i64,
    pub west_total: i64,
}

#[cfg(unix)]
pub(in crate::scenarios::mv_recovery) fn prove_positions(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    point: CompactionOracle<'_>,
    artifacts: &Path,
) -> Result<String> {
    use anyhow::{Context, ensure};
    use novarocks_test_support::{ManagedCommand, capture_command_until};
    use std::{fs, os::unix::fs::OpenOptionsExt};

    let CompactionOracle {
        state,
        result,
        old_state,
        compacted_state,
        applied_state,
        result_snapshot,
        count_column,
        east_count,
        east_total,
        west_count,
        west_total,
    } = point;
    let scala = artifacts.join("prove-dv.scala");
    fs::write(
        &scala,
        format!(
            r#"try {{
  import org.apache.iceberg.{{DeleteFile, FileFormat}}
  import org.apache.iceberg.data.BaseDeleteLoader
  import org.apache.iceberg.io.InputFile
  import org.apache.iceberg.spark.Spark3Util
  import scala.collection.JavaConverters._

  val stateName = "ice_rest.ns.{state}"
  val table = Spark3Util.loadIcebergTable(spark, stateName)
  require(table.currentSnapshot().snapshotId() == {applied_state}L, "the oracle did not open B's exact T")
  require(table.currentSnapshot().parentId() == {compacted_state}L, "B used the wrong physical T parent")
  def eastPosition(snapshot: Long) = {{
    val rows = spark.read.format("iceberg").option("snapshot-id", snapshot.toString).load(stateName)
      .where("_mv_key_0 = 'east'").select("_file", "_pos").collect()
    require(rows.length == 1, s"T snapshot $snapshot did not contain exactly one east group")
    (rows(0).getString(0), rows(0).getLong(1))
  }}
  val (oldPath, oldPos) = eastPosition({old_state}L)
  val (path, pos) = eastPosition({compacted_state}L)
  require(oldPath != path, "the rewrite did not move the east group to a new data file")

  val tasks = table.newScan().useSnapshot({applied_state}L).planFiles()
  try {{
    val related = tasks.iterator().asScala.filter(_.file().location() == path)
      .flatMap(_.deletes().asScala).toList
    require(related.size == 1, "B did not publish one position proof for the compacted east file")
    val dv = related.head
    require(dv.format() == FileFormat.PUFFIN && dv.referencedDataFile() == path, "B's Puffin does not target the independently located compacted file")
    require(dv.contentOffset() != null && dv.contentSizeInBytes() != null, "B's Puffin lacks an actual blob range")
    val loader = new BaseDeleteLoader(new java.util.function.Function[DeleteFile, InputFile] {{
      override def apply(file: DeleteFile): InputFile = table.io().newInputFile(file)
    }})
    val deletes = loader.loadPositionDeletes(java.util.Collections.singletonList(dv), path)
    require(deletes.cardinality() == 1L && deletes.isDeleted(pos), "B's actual DV does not delete exactly the compacted east position")
    val dvPath = dv.location()
    val dvOffset = dv.contentOffset()
    val dvLength = dv.contentSizeInBytes()
    println(s"NOVAROCKS_T_DV_EXACT parent={compacted_state} applied={applied_state} file=$path position=$pos prior_file=$oldPath prior_position=$oldPos puffin=$dvPath offset=$dvOffset length=$dvLength")
  }} finally {{
    tasks.close()
  }}

  val result = spark.read.format("iceberg").option("snapshot-id", "{result_snapshot}")
    .load("ice_rest.ns.{result}").select("region", "{count_column}", "total").orderBy("region").collect()
  require(result.length == 2 && result(0).getString(0) == "east" && result(0).getLong(1) == {east_count}L && result(0).getLong(2) == {east_total}L &&
    result(1).getString(0) == "west" && result(1).getLong(1) == {west_count}L && result(1).getLong(2) == {west_total}L,
    "Spark's independent pinned S bag differs")
  println("NOVAROCKS_T_DV_S_BAG snapshot={result_snapshot} rows=2")
}} catch {{ case error: Throwable => error.printStackTrace(); System.exit(1) }}
"#
        ),
    )?;
    let program =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docker/iceberg-rest/spark-shell.sh");
    let private = fixture.rest_fixture();
    let env = private.runtime_env_file()?;
    let workspace = private.workspace_root();
    let mut command = ManagedCommand::new(&program);
    command
        .arg(&scala)
        .env("NOVA_ENV_REST_ENV_FILE", &env)
        .env("NOVAROCKS_WORKSPACE_ROOT", workspace)
        .observe_group_exit_until(context.deadline());
    fs::write(
        artifacts.join("oracle-command.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "program": program, "arguments": [scala], "environment_locators": {
                "NOVA_ENV_REST_ENV_FILE": env, "NOVAROCKS_WORKSPACE_ROOT": workspace,
            },
        }))?,
    )?;
    let log = |name| {
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(artifacts.join(name))
    };
    let out = capture_command_until(
        command,
        log("oracle.stdout")?,
        log("oracle.stderr")?,
        context.deadline(),
    )?;
    let prefix = format!("NOVAROCKS_T_DV_EXACT parent={compacted_state} applied={applied_state} ");
    let stdout = String::from_utf8_lossy(&out.output.stdout);
    let mut position_receipts = stdout
        .lines()
        .map(str::trim)
        .filter(|line| line.starts_with(&prefix));
    let position = position_receipts
        .next()
        .filter(|_| position_receipts.next().is_none())
        .map(str::to_owned);
    let bag_accepted = stdout
        .lines()
        .map(str::trim)
        .any(|line| line == format!("NOVAROCKS_T_DV_S_BAG snapshot={result_snapshot} rows=2"));
    fs::write(
        artifacts.join("oracle-exit.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "exit": out.output.status.code(), "timed_out": out.timed_out,
            "local_group_exited": out.group_exit_observed(), "failures": out.failures,
            "position": position, "visible_bag_proved": bag_accepted,
        }))?,
    )?;
    ensure!(
        out.output.status.success()
            && !out.timed_out
            && out.failures.is_empty()
            && out.group_exit_observed()
            && position.is_some()
            && bag_accepted,
        "independent Spark DV and pinned S oracle did not both complete"
    );
    out.release_diagnostics()?;
    position.context("Spark did not produce an exact DV receipt")
}

#[cfg(not(unix))]
pub(in crate::scenarios::mv_recovery) fn prove_positions(
    _: &ScenarioContext,
    _: &ManagedMvRestFixture,
    _: CompactionOracle<'_>,
    _: &Path,
) -> Result<String> {
    anyhow::bail!("independent Spark DV oracle requires the Unix fixture runner")
}
