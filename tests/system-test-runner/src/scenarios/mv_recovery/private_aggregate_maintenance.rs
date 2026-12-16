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

use super::super::mv_uea7_documents::{commit_updates, load_metadata, wire};
use super::{ManagedMvRestFixture, ScenarioContext, window_snapshot};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value, json};
use std::{collections::BTreeSet, fs, path::Path};

const STATE_RECORD: &str = "novarocks.doc.v2.record.novarocks.mv.aggregate-state~aggregate-state";
const LATEST_STATE: &str = "novarocks.doc.v2.slot.novarocks.mv.aggregate-state~latest-state";
const LAYOUT_ROOT: &str = "novarocks.doc.v2.root.novarocks.mv.aggregate-state";
const STATE_OWNER: &str = "novarocks.mv.aggregate-state";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum MaintenanceCase {
    ExpirePublished,
    RewriteAndExpire,
    RewriteExpireDropProof,
}

impl MaintenanceCase {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::ExpirePublished => "expire-published",
            Self::RewriteAndExpire => "rewrite-and-expire",
            Self::RewriteExpireDropProof => "rewrite-expire-drop-proof",
        }
    }
}

pub(super) struct MaintenanceObservation {
    state: Value,
    head: i64,
    requires_source_rebuild: bool,
}

impl MaintenanceObservation {
    pub(super) fn expected_state(&self) -> &Value {
        &self.state
    }

    pub(super) fn expected_state_head(&self) -> i64 {
        self.head
    }

    pub(super) fn requires_source_rebuild(&self) -> bool {
        self.requires_source_rebuild
    }
}

/// External maintenance uses the isolated fixture's direct endpoints after
/// the original FE exits. The caller opens the successor's REFRESH observation
/// window after this preparation completes.
pub(super) fn prepare_case(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    namespace: &str,
    state_table: &str,
    published_state: i64,
    ahead: &Value,
    case: MaintenanceCase,
) -> Result<MaintenanceObservation> {
    ensure!(
        !namespace.is_empty()
            && namespace
                .bytes()
                .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == b'_')
            && novarocks_connector_api::connector::is_aggregate_state_table_name(state_table),
        "aggregate maintenance requires the exact private Iceberg table name"
    );
    let rest = fixture.rest_uri();
    let actual = load_metadata(context, rest, namespace, state_table)?;
    ensure!(
        actual == *ahead,
        "private T changed before external maintenance"
    );
    let original_head = window_snapshot(ahead)?;
    ensure!(
        original_head != published_state
            && snapshot(ahead, original_head)?["parent-snapshot-id"].as_i64()
                == Some(published_state)
            && snapshot(ahead, published_state).is_ok(),
        "external maintenance requires the published T snapshot and its incremental child"
    );
    let original_snapshots = snapshot_ids(ahead)?;
    let latest = require_latest_proof(ahead, original_head)?;
    let layout = ahead["properties"][LAYOUT_ROOT]
        .as_str()
        .context("private T has no layout root")?;
    let layout_key = format!("novarocks.doc.v2.rev.{layout}");
    let artifacts = context.scenario_root().join(format!(
        "aggregate-maintenance-{}-{state_table}",
        case.label(),
    ));
    fs::create_dir(&artifacts)?;
    write_json(&artifacts, "00-held-head.json", ahead)?;

    let mut state = actual;
    let mut expected_snapshots = original_snapshots;
    let mut expired = vec![published_state];
    let mut head = original_head;
    if case != MaintenanceCase::ExpirePublished {
        let spark_head = spark_rewrite(context, fixture, namespace, state_table, head, &artifacts)?;
        state = load_metadata(context, rest, namespace, state_table)?;
        write_json(&artifacts, "01-real-file-rewrite.json", &state)?;
        head = window_snapshot(&state)?;
        ensure!(
            head == spark_head
                && head != original_head
                && state["table-uuid"] == ahead["table-uuid"]
                && state["current-schema-id"] == ahead["current-schema-id"]
                && state["default-spec-id"] == ahead["default-spec-id"],
            "external rewrite did not advance the same exact T layout"
        );
        let rewrite = snapshot(&state, head)?;
        ensure!(
            rewrite["parent-snapshot-id"].as_i64() == Some(original_head)
                && rewrite["summary"]["operation"] == "replace"
                && positive_count(&rewrite["summary"]["added-data-files"])
                && positive_count(&rewrite["summary"]["deleted-data-files"]),
            "Spark did not publish a real content-preserving file replacement"
        );
        ensure!(expected_snapshots.insert(head) && snapshot_ids(&state)? == expected_snapshots);
        expired.push(original_head);
    }
    ensure!(
        state["properties"][LATEST_STATE] == latest
            && state["properties"][LAYOUT_ROOT] == ahead["properties"][LAYOUT_ROOT]
            && state["properties"][&layout_key] == ahead["properties"][&layout_key],
        "external rewrite altered the exact original latest state or layout proof"
    );

    for id in &expired {
        ensure!(expected_snapshots.remove(id));
    }
    let before_expiry = state;
    state = commit_updates(
        context,
        rest,
        namespace,
        state_table,
        &before_expiry,
        vec![json!({"action":"remove-snapshots", "snapshot-ids":expired})],
        case.label(),
    )?;
    write_json(&artifacts, "02-history-expired.json", &state)?;
    ensure!(
        window_snapshot(&state)? == head
            && snapshot_ids(&state)? == expected_snapshots
            && state["table-uuid"] == before_expiry["table-uuid"]
            && state["properties"] == before_expiry["properties"]
            && snapshot(&state, head)? == snapshot(&before_expiry, head)?,
        "external expiry changed something other than the requested retained history"
    );

    let requires_source_rebuild = case == MaintenanceCase::RewriteExpireDropProof;
    if requires_source_rebuild {
        let proved = state;
        state = commit_updates(
            context,
            rest,
            namespace,
            state_table,
            &proved,
            vec![json!({"action":"remove-properties", "removals":[LATEST_STATE]})],
            "rewritten-state-remove-latest-proof",
        )?;
        write_json(&artifacts, "03-latest-proof-removed.json", &state)?;
        let mut expect_properties = proved["properties"].clone();
        ensure!(
            expect_properties
                .as_object_mut()
                .context("T has no properties")?
                .remove(LATEST_STATE)
                .is_some()
        );
        ensure!(
            window_snapshot(&state)? == head
                && snapshot_ids(&state)? == expected_snapshots
                && state["table-uuid"] == proved["table-uuid"]
                && state["properties"] == expect_properties
                && snapshot(&state, head)? == snapshot(&proved, head)?,
            "negative fixture moved the rewritten head or removed additional proof"
        );
    }
    write_json(
        &artifacts,
        "prepared.json",
        &json!({
            "case": case.label(), "state_table": state_table, "state_uuid": state["table-uuid"],
            "published_state": published_state, "original_state": original_head, "observed_main": head,
            "expired_snapshots": expired, "retained_snapshots": expected_snapshots,
            "latest_proof_retained": !requires_source_rebuild,
            "needs_source_rebuild": requires_source_rebuild,
        }),
    )?;
    Ok(MaintenanceObservation {
        state,
        head,
        requires_source_rebuild,
    })
}

fn require_latest_proof(metadata: &Value, writer: i64) -> Result<Value> {
    let latest = &metadata["properties"][LATEST_STATE];
    let slot: wire::Slot =
        serde_json::from_str(latest.as_str().context("latest T record is absent")?)?;
    let frame = &snapshot(metadata, writer)?["summary"][STATE_RECORD];
    let record = wire::record(frame.as_str().context("T writer has no state record")?)?;
    let binding = record
        .binding
        .as_deref()
        .context("T record has no layout identity")?;
    let layout = metadata["properties"][LAYOUT_ROOT]
        .as_str()
        .context("T has no layout root")?;
    let version: wire::Version = serde_json::from_str(
        metadata["properties"][format!("novarocks.doc.v2.rev.{layout}")]
            .as_str()
            .context("T layout document is absent")?,
    )?;
    let mut expected = wire::unhex(binding)?;
    expected.extend_from_slice(&record.payload);
    ensure!(
        slot.v == 2
            && slot.owner == STATE_OWNER
            && slot.name == "latest-state"
            && slot.format.owner == STATE_OWNER
            && slot.format.name == "latest-state"
            && slot.format.version == 1
            && slot.writer == Some(writer)
            && URL_SAFE_NO_PAD.decode(slot.content)? == expected
            && layout == binding
            && version.id == binding
            && version.identity()? == binding
            && version.owner == STATE_OWNER
            && version.name == "layout"
            && wire::proto_fields(&record.payload)?
                .iter()
                .any(|(tag, bytes)| *tag == 4 && bytes == &[1]),
        "latest T property does not prove the exact original incremental state and layout"
    );
    Ok(latest.clone())
}

fn snapshot(metadata: &Value, id: i64) -> Result<&Value> {
    metadata["snapshots"]
        .as_array()
        .context("T history is absent")?
        .iter()
        .find(|snap| snap["snapshot-id"].as_i64() == Some(id))
        .with_context(|| format!("T snapshot {id} is absent"))
}

fn snapshot_ids(metadata: &Value) -> Result<BTreeSet<i64>> {
    metadata["snapshots"]
        .as_array()
        .context("T history is absent")?
        .iter()
        .map(|snap| {
            snap["snapshot-id"]
                .as_i64()
                .context("T snapshot has no exact ID")
        })
        .collect()
}

fn positive_count(count: &Value) -> bool {
    count
        .as_str()
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|value| value > 0)
}

fn write_json(directory: &Path, name: &str, value: &Value) -> Result<()> {
    fs::write(directory.join(name), serde_json::to_vec_pretty(value)?)?;
    Ok(())
}

#[cfg(unix)]
pub(super) fn spark_rewrite(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    namespace: &str,
    table: &str,
    before: i64,
    artifacts: &Path,
) -> Result<i64> {
    use novarocks_test_support::{ManagedCommand, capture_command_until};
    use std::os::unix::fs::OpenOptionsExt;

    let scala = artifacts.join("rewrite.scala");
    fs::write(
        &scala,
        format!(
            r#"try {{
  import org.apache.iceberg.spark.Spark3Util
  val qualified = "ice_rest_mv.{namespace}.{table}"
  val table = Spark3Util.loadIcebergTable(spark, qualified)
  val before = table.currentSnapshot().snapshotId()
  require(before == {before}L, "Spark opened a different initial state head")
  val oldRows = spark.read.format("iceberg").option("snapshot-id", before.toString).load(qualified)
  oldRows.select("_mv_key_0","_file","_pos").collect().filter(_.getString(0) == "east").foreach {{ row =>
    val encoded = java.util.Base64.getEncoder.encodeToString(row.getString(1).getBytes("UTF-8"))
    println(s"NOVAROCKS_T_EAST_ORIGINAL $before $encoded ${{row.getLong(2)}}")
  }}
  val report = spark.sql("CALL ice_rest_mv.system.rewrite_data_files(table => '{namespace}.{table}', options => map('rewrite-all', 'true'))").collect()
  require(report.nonEmpty && report.head.getAs[java.lang.Number]("rewritten_data_files_count").longValue() > 0, "Spark did not rewrite any state files")
  table.refresh()
  val after = table.currentSnapshot()
  require(after.snapshotId() != before && after.parentId() == before && after.operation() == "replace", "Spark did not advance T with one replacement")
  val newRows = spark.read.format("iceberg").option("snapshot-id", after.snapshotId().toString).load(qualified)
  require(oldRows.take(1).nonEmpty && oldRows.exceptAll(newRows).take(1).isEmpty && newRows.exceptAll(oldRows).take(1).isEmpty, "Spark replacement did not prove the nonempty durable state bag")
  println(s"NOVAROCKS_T_REWRITE_BAG_EQUAL before=$before after=${{after.snapshotId()}}")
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
    write_json(
        artifacts,
        "spark-command.json",
        &json!({
            "program":program, "arguments":[scala], "environment_locators":{
                "NOVA_ENV_REST_ENV_FILE":env, "NOVAROCKS_WORKSPACE_ROOT":workspace,
            },
        }),
    )?;
    let log = |name| {
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(artifacts.join(name))
    };
    let result = capture_command_until(
        command,
        log("spark.stdout")?,
        log("spark.stderr")?,
        context.deadline(),
    )?;
    let prefix = format!("NOVAROCKS_T_REWRITE_BAG_EQUAL before={before} after=");
    let stdout = String::from_utf8_lossy(&result.output.stdout);
    let mut same_bag_heads = stdout
        .lines()
        .filter_map(|line| line.trim().strip_prefix(&prefix)?.parse::<i64>().ok());
    let same_bag_head = same_bag_heads
        .next()
        .filter(|_| same_bag_heads.next().is_none());
    write_json(
        artifacts,
        "spark-exit.json",
        &json!({
            "exit":result.output.status.code(), "timed_out":result.timed_out,
            "local_group_exited":result.group_exit_observed(), "failures":result.failures,
            "equal_bag_snapshot":same_bag_head,
        }),
    )?;
    ensure!(
        result.output.status.success()
            && !result.timed_out
            && result.failures.is_empty()
            && result.group_exit_observed()
            && same_bag_head.is_some(),
        "Spark did not establish a real T replacement and the full same-snapshot state bag: {}",
        artifacts.display(),
    );
    result.release_diagnostics()?;
    same_bag_head.context("Spark replacement did not identify its new head")
}

#[cfg(not(unix))]
pub(super) fn spark_rewrite(
    _: &ScenarioContext,
    _: &ManagedMvRestFixture,
    _: &str,
    _: &str,
    _: i64,
    _: &Path,
) -> Result<i64> {
    anyhow::bail!("private Spark state replacement requires the Unix fixture runner")
}
