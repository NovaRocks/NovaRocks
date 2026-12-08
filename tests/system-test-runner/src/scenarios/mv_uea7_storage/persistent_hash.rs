// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this
// file to you under the Apache License, Version 2.0 (the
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

use super::{
    CATALOG, NAMESPACE, ScenarioContext, SqlSession, TestClusterOwner, WRITE_SESSION_MARKER,
    control_plan, current_mv_storage_name, execute, load_metadata, publication_points,
    require_preconfigured_catalog, select_catalog_and_namespace, state_binding, summary,
};
use crate::scenarios::mv_uea7_documents::wire::{Version, proto_fields, record};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{CrossProcessCluster, process_resources::ProcessLaunchIdentity};
use serde::Serialize;
use serde_json::json;
use std::{fs, path::Path};

const SOURCE: &str = "hash_source";
const EMPTY_SOURCE: &str = "hash_empty_source";
const STATE_RECORD: &str = "novarocks.doc.v2.record.novarocks.mv.aggregate-state~aggregate-state";
const RESULT_RECORD: &str = "novarocks.doc.v2.record.novarocks.mv~publication";
const LAYOUT_ROOT: &str = "novarocks.doc.v2.root.novarocks.mv.aggregate-state";
const CASES: [(&str, &str); 4] = [
    ("int", "SELECT k, COUNT(*) AS n FROM hash_source GROUP BY k"),
    // The floating key belongs to the persistent group. The visible result
    // omits its order-dependent representative for equal signed zeros.
    (
        "pair",
        "SELECT k, COUNT(*) AS n FROM hash_source GROUP BY d, k",
    ),
    (
        "list",
        "SELECT xs, COUNT(*) AS n FROM hash_source GROUP BY xs",
    ),
    ("global", "SELECT COUNT(*) AS n FROM hash_empty_source"),
];

#[derive(Serialize)]
struct StateWrite {
    variant: &'static str,
    test_case: &'static str,
    result_table: String,
    state_table: String,
    state_uuid: String,
    snapshot: i64,
    layout_revision: String,
    writer: String,
    query_id: String,
    pages: usize,
    update_count: Option<u64>,
    backend_task_deltas: Vec<f64>,
}

struct CreatedView {
    name: String,
    storage: Option<String>,
    state: Option<String>,
}

#[derive(Serialize, Eq, PartialEq)]
struct ProcessInventory {
    roles: Vec<ProcessLaunchIdentity>,
    backend_process_ids: Vec<String>,
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    primary: &mut SqlSession,
    fixture: &super::ManagedMvRestFixture,
) -> Result<()> {
    let artifacts = context.scenario_root().join("aggregate-persistent-hash");
    fs::create_dir(&artifacts)?;
    let rest = fixture.rest_uri();
    let mut created = Vec::new();
    let mut sources = Vec::new();
    let checked = (|| {
        for (name, sql) in [
            (
                SOURCE,
                "CREATE TABLE hash_source (k BIGINT, d DOUBLE, xs ARRAY(INTEGER)) WITH (format_version=3)",
            ),
            (
                EMPTY_SOURCE,
                "CREATE TABLE hash_empty_source (k BIGINT) WITH (format_version=3)",
            ),
        ] {
            execute(context, primary, "create exact hash inputs", sql)?;
            sources.push(name);
        }
        execute(
            context,
            primary,
            "write witnessed NULL, signed zero, NaN and integer array inputs",
            "INSERT INTO hash_source VALUES \
             (NULL, CAST('0.0' AS DOUBLE), ARRAY[1, CAST(NULL AS INTEGER)]), \
             (21, CAST('0.0' AS DOUBLE), ARRAY[1, 2]), \
             (21, CAST('-0.0' AS DOUBLE), ARRAY[2, 1]), \
             (22, CAST('-0.0' AS DOUBLE), CAST(ARRAY[] AS ARRAY(INTEGER))), \
             (21, CAST('NaN' AS DOUBLE), ARRAY[1, 2]), \
             (21, CAST('NaN' AS DOUBLE), ARRAY[1, 2]), \
             (-7, NULL, NULL)",
        )?;
        let input = load_metadata(context, rest, NAMESPACE, SOURCE)?;
        let input_snapshot = snapshot(&input)?;
        let input_uuid = input["table-uuid"]
            .as_str()
            .context("hash source has no exact table UUID")?;
        ensure!(
            input_uuid.len() == 36
                && input_uuid
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() || byte == b'-')
        );
        let primary_processes = inventory(context.handle())?;
        let mut writes = publish_cases(
            context,
            primary,
            None,
            rest,
            "primary",
            input_snapshot,
            &mut created,
        )?;
        ensure!(primary_processes == inventory(context.handle())?);
        write_json(
            &artifacts,
            "primary.json",
            &json!({"processes": primary_processes, "writes": writes}),
        )?;

        let mut launch =
            fixture.static_launch_at(&artifacts.join("peer-catalogs.toml"), CATALOG, rest)?;
        launch.rpc_trust_fixture = launch
            .rpc_trust_fixture
            .with_deployment_id("mv_hash_peer")?;
        let mut peer = context.launch_peer_cluster("mv-hash-peer", launch)?;
        let peer_result = (|| {
            let peer_processes = inventory(&peer)?;
            ensure!(
                primary_processes
                    .roles
                    .iter()
                    .all(|a| peer_processes.roles.iter().all(|b| a.pid != b.pid))
                    && primary_processes
                        .backend_process_ids
                        .iter()
                        .all(|id| !peer_processes.backend_process_ids.contains(id)),
                "persistent hash writers did not use two distinct process sets"
            );
            let mut session = SqlSession::new(
                peer.sql_user(),
                peer.runtime().fe_trino_port,
                context.deadline(),
            )?;
            require_preconfigured_catalog(&mut session, CATALOG, context.deadline())?;
            select_catalog_and_namespace(context, &mut session, CATALOG)?;
            let peer_writes = publish_cases(
                context,
                &mut session,
                Some(&peer),
                rest,
                "peer",
                input_snapshot,
                &mut created,
            )?;
            ensure!(peer_processes == inventory(&peer)?);
            write_json(
                &artifacts,
                "peer.json",
                &json!({"processes": peer_processes, "writes": peer_writes}),
            )?;
            Ok(peer_writes)
        })();
        let exited = peer.shutdown().and_then(|()| {
            ensure!(
                peer.writer_exit_observed(),
                "persistent hash peer has no actual role-exit proof"
            );
            write_json(
                &artifacts,
                "peer-exit.json",
                &json!({"actual_role_exit": true}),
            )
        });
        writes.extend(control_plan::with_cleanup(peer_result, exited)?);
        ensure!(input == load_metadata(context, rest, NAMESPACE, SOURCE)?);
        let empty = load_metadata(context, rest, NAMESPACE, EMPTY_SOURCE)?;
        ensure!(empty["snapshots"].as_array().is_some_and(Vec::is_empty));
        spark_oracle(
            context,
            fixture,
            (input_uuid, input_snapshot),
            &writes,
            &artifacts,
        )
    })();
    let cleanup = remove_fixtures(context, primary, rest, created, sources);
    control_plan::with_cleanup(checked, cleanup)
}

fn publish_cases(
    context: &mut ScenarioContext,
    sql: &mut SqlSession,
    peer: Option<&CrossProcessCluster>,
    rest: &str,
    variant: &'static str,
    source_snapshot: i64,
    created: &mut Vec<CreatedView>,
) -> Result<Vec<StateWrite>> {
    sql.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    CASES
        .into_iter()
        .map(|(test_case, query)| {
            let result_table = format!("hash_{variant}_{test_case}");
            execute(
                context,
                sql,
                "declare the hash ownership fixture",
                &format!("CREATE MATERIALIZED VIEW {result_table} AS {query}"),
            )?;
            created.push(CreatedView {
                name: result_table.clone(),
                storage: None,
                state: None,
            });
            let created = created.last_mut().expect("the result just registered");
            let storage = current_mv_storage_name(context, rest, NAMESPACE, &result_table)?;
            created.storage = Some(storage.clone());
            let result = load_metadata(context, rest, NAMESPACE, &storage)?;
            let (state_table, state_uuid) = state_binding(&result)?;
            created.state = Some(state_table.clone());
            let suffix = state_table
                .strip_prefix("__novarocks_mv_state_")
                .context("hash T name does not use the exact private family")?;
            ensure!(suffix.len() == 32 && suffix.bytes().all(|byte| byte.is_ascii_hexdigit()));
            let empty = load_metadata(context, rest, NAMESPACE, &state_table)?;
            ensure!(empty["snapshots"].as_array().is_some_and(Vec::is_empty));
            ensure!(empty["table-uuid"].as_str() == Some(state_uuid.as_str()));
            let before = tasks(peer.unwrap_or_else(|| context.handle()))?;
            context.action("publish typed group hashes through aggregate MV refresh");
            let terminal = sql.execute(format!("REFRESH MATERIALIZED VIEW {result_table}"))?;
            let after = tasks(peer.unwrap_or_else(|| context.handle()))?;
            let backend_task_deltas: Vec<_> = after
                .iter()
                .zip(before)
                .map(|(after, before)| after - before)
                .collect();
            ensure!(
                backend_task_deltas.iter().all(|delta| *delta >= 0.0)
                    && backend_task_deltas.iter().any(|delta| *delta > 0.0),
                "refresh did not create BE Tasks for {result_table}"
            );
            let state = load_metadata(context, rest, NAMESPACE, &state_table)?;
            ensure!(state["table-uuid"].as_str() == Some(state_uuid.as_str()));
            ensure!(
                state["snapshots"]
                    .as_array()
                    .is_some_and(|snapshots| snapshots.len() == 1)
            );
            let head = snapshot(&state)?;
            let state_summary = summary(&state, head)?;
            let layout_revision = require_frozen_hash_layout(&state, state_summary)?;
            let writer = state_summary[WRITE_SESSION_MARKER]
                .as_str()
                .context("state snapshot lacks its original writer")?
                .to_owned();
            let publication = load_metadata(context, rest, NAMESPACE, &storage)?;
            ensure!(state_binding(&publication)? == (state_table.clone(), state_uuid.clone()));
            let p_summary = summary(&publication, snapshot(&publication)?)?;
            if test_case == "global" {
                let p = record(
                    p_summary[RESULT_RECORD]
                        .as_str()
                        .context("global P is absent")?,
                )?;
                ensure!(
                    novarocks_cluster_harness::mv_snapshot_oracle::compact_publication(
                        &p.payload, true,
                    )?
                    .state_snapshot
                        == Some(head)
                );
            } else {
                ensure!(publication_points(p_summary)? == (head, source_snapshot));
            }
            Ok(StateWrite {
                variant,
                test_case,
                result_table,
                state_table,
                state_uuid,
                snapshot: head,
                layout_revision,
                writer,
                query_id: terminal.query_id,
                pages: terminal.pages,
                update_count: terminal.update_count,
                backend_task_deltas,
            })
        })
        .collect()
}

fn require_frozen_hash_layout(
    state: &serde_json::Value,
    summary: &serde_json::Value,
) -> Result<String> {
    let id = state["properties"][LAYOUT_ROOT]
        .as_str()
        .context("T is missing its exact layout root")?;
    let state_record = record(
        summary[STATE_RECORD]
            .as_str()
            .context("T has no state record")?,
    )?;
    ensure!(state_record.binding.as_deref() == Some(id));
    let stored: Version = serde_json::from_str(
        state["properties"][format!("novarocks.doc.v2.rev.{id}")]
            .as_str()
            .context("T has no exact layout document")?,
    )?;
    ensure!(
        stored.id == id
            && stored.identity()? == id
            && stored.owner == "novarocks.mv.aggregate-state"
            && stored.name == "layout"
            && stored.format.owner == stored.owner
            && stored.format.name == stored.name
            && stored.format.version == 1
    );
    let fields = proto_fields(&stored.bytes()?)?;
    let hash = fields
        .iter()
        .find(|(tag, _)| *tag == 2)
        .context("aggregate layout has no hash declaration")?;
    ensure!(
        proto_fields(&hash.1)?
            == [
                (1, vec![1]),
                (2, vec![0xcb, 0xf2, 0x9c, 0xe4, 0x84, 0x22, 0x23, 0x25]),
                (3, vec![1]),
            ],
        "the T layout did not preserve the frozen V1 hash and BIGINT bit mapping"
    );
    Ok(id.to_owned())
}

fn inventory(cluster: &CrossProcessCluster) -> Result<ProcessInventory> {
    let roles = cluster.recheck_live_process_launch_identities()?;
    let topology = cluster.launched_backend_topology()?;
    ensure!(
        roles.len() == 4
            && topology.len() == 3
            && topology.iter().all(|row| row.is_eligible_live())
    );
    let backend_process_ids = topology
        .into_iter()
        .map(|row| row.verified_process_id().map(|id| id.to_string()))
        .collect::<Result<_>>()?;
    ensure!(roles == cluster.recheck_live_process_launch_identities()?);
    Ok(ProcessInventory {
        roles,
        backend_process_ids,
    })
}

fn tasks(cluster: &CrossProcessCluster) -> Result<Vec<f64>> {
    (0..cluster.be_count())
        .map(|index| cluster.backend_task_execution_tasks_created(index))
        .collect()
}

fn snapshot(metadata: &serde_json::Value) -> Result<i64> {
    metadata["current-snapshot-id"]
        .as_i64()
        .context("hash fixture has no committed snapshot")
}

fn write_json(artifacts: &Path, file: &str, value: &serde_json::Value) -> Result<()> {
    fs::write(artifacts.join(file), serde_json::to_vec_pretty(value)?)?;
    Ok(())
}

fn remove_fixtures(
    context: &mut ScenarioContext,
    sql: &mut SqlSession,
    rest: &str,
    created: Vec<CreatedView>,
    sources: Vec<&str>,
) -> Result<()> {
    let mut cleanup = Ok(());
    for CreatedView {
        name,
        storage,
        state,
    } in created.into_iter().rev()
    {
        let dropped = execute(
            context,
            sql,
            "remove both result and owned hash state",
            &format!("DROP MATERIALIZED VIEW {name}"),
        );
        let absence = dropped.and_then(|()| {
            let view = current_mv_storage_name(context, rest, NAMESPACE, &name)
                .err()
                .context("dropped hash View remains in the catalog")?;
            ensure!(
                view.downcast_ref::<reqwest::Error>()
                    .and_then(reqwest::Error::status)
                    == Some(reqwest::StatusCode::NOT_FOUND),
                "could not prove View {name} is absent: {view:#}"
            );
            for name in storage.iter().chain(state.iter()) {
                let error = match load_metadata(context, rest, NAMESPACE, name) {
                    Ok(_) => anyhow::bail!("dropped hash table {name} remains in the catalog"),
                    Err(error) => error,
                };
                ensure!(
                    error
                        .downcast_ref::<reqwest::Error>()
                        .and_then(|error| error.status())
                        == Some(reqwest::StatusCode::NOT_FOUND),
                    "could not prove {name} is absent: {error:#}"
                );
            }
            Ok(())
        });
        cleanup = control_plan::with_cleanup(cleanup, absence);
    }
    for source in sources.into_iter().rev() {
        cleanup = control_plan::with_cleanup(
            cleanup,
            execute(
                context,
                sql,
                "drop an isolated hash input",
                &format!("DROP TABLE {source}"),
            ),
        );
    }
    cleanup
}

#[cfg(unix)]
fn spark_oracle(
    context: &ScenarioContext,
    fixture: &super::ManagedMvRestFixture,
    source: (&str, i64),
    writes: &[StateWrite],
    artifacts: &Path,
) -> Result<()> {
    use novarocks_test_support::{ManagedCommand, capture_command_until};
    use std::os::unix::fs::OpenOptionsExt;

    let expected_receipt_keys = writes
        .iter()
        .map(|write| format!("{}/{}", write.variant, write.test_case))
        .collect::<std::collections::BTreeSet<_>>();
    let targets = writes
        .iter()
        .map(|write| {
            format!(
                "HashTarget(\"{}\", \"{}\", \"{}\", \"{}\", {}L)",
                write.variant, write.test_case, write.state_table, write.state_uuid, write.snapshot
            )
        })
        .collect::<Vec<_>>()
        .join(",\n  ");
    let scala = artifacts.join("persistent-hash.scala");
    let program =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docker/iceberg-rest/spark-shell.sh");
    let spark_fixture = fixture.rest_fixture();
    let environment = spark_fixture.runtime_env_file()?;
    let workspace = spark_fixture.workspace_root();
    fs::write(
        &scala,
        include_str!("persistent_hash.scala")
            .replace("__INPUT_UUID__", source.0)
            .replace("__INPUT_SNAPSHOT__", &source.1.to_string())
            .replace("__STATE_TARGETS__", &targets),
    )?;
    let mut command = ManagedCommand::new(&program);
    command
        .arg(&scala)
        .env("NOVA_ENV_REST_ENV_FILE", &environment)
        .env("NOVAROCKS_WORKSPACE_ROOT", workspace)
        .observe_group_exit_until(context.deadline());
    write_json(
        artifacts,
        "spark-command.json",
        &json!({
            "program": program, "arguments": [scala], "environment_locators": {
                "NOVA_ENV_REST_ENV_FILE": environment, "NOVAROCKS_WORKSPACE_ROOT": workspace,
            }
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
    let out = capture_command_until(
        command,
        log("spark.stdout")?,
        log("spark.stderr")?,
        context.deadline(),
    )?;
    let stdout = String::from_utf8_lossy(&out.output.stdout);
    let receipts: Vec<_> = stdout
        .lines()
        .filter_map(|line| line.trim().strip_prefix("MV_PERSISTED_HASH_VERIFIED "))
        .collect();
    let actual_receipt_keys = receipts
        .iter()
        .filter_map(|receipt| receipt.split_once(' ').map(|(key, _)| key.to_owned()))
        .collect::<std::collections::BTreeSet<_>>();
    write_json(
        artifacts,
        "spark-exit.json",
        &json!({
            "exit": out.output.status.code(), "timed_out": out.timed_out,
            "local_group_exited": out.group_exit_observed(), "failures": out.failures,
            "verified_targets": receipts,
        }),
    )?;
    ensure!(
        out.output.status.success()
            && !out.timed_out
            && out.failures.is_empty()
            && out.group_exit_observed()
            && actual_receipt_keys == expected_receipt_keys
            && receipts.len() == writes.len(),
        "Spark did not read and verify every exact hash snapshot"
    );
    out.release_diagnostics()?;
    Ok(())
}

#[cfg(not(unix))]
fn spark_oracle(
    _: &ScenarioContext,
    _: &super::ManagedMvRestFixture,
    _: (&str, i64),
    _: &[StateWrite],
    _: &Path,
) -> Result<()> {
    anyhow::bail!("independent Spark hash proof requires the Unix fixture runner")
}
