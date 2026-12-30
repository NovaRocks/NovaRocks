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

//! Explicit calibration and confirmation of query memory during a local sort.
use super::{
    connector::{create_catalog, create_warehouse, with_cleanup},
    declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST},
    execution_failure::{
        assert_healthy_terminal, assert_query_memory_per_node_error,
        assert_query_memory_per_node_terminal, check_limit_message, check_payload_columns,
        observe_zero_row_failure, run_original_pending, terminal_json, write_artifact,
    },
    observation_records::{num, records},
    query_lifecycle::{await_resource_convergence, observed_statement, resource_snapshot},
    query_output::require_three_backends,
    sql_execution_controls::{SelectedStatement, SqlIntentOwner},
};
use crate::{
    actors::{
        sql::{self, SqlSession, StatementResult, TrinoValue},
        trino_protocol::TrinoClient,
    },
    scenario::{
        Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
        ScenarioLaunchConfig, ScenarioObservation,
    },
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    LaunchProfile, QueryLifecycleFailureSite, QueryLifecycleStructuredSnapshot, TestClusterOwner,
    test_sessions::ClusterTestSessionPlan,
};
use novarocks_observation_markers::{ObservationAction, SORT_SEGMENTS_RETAINED, TASK_PREPARED_DOP};
use novarocks_test_trino_client::TrinoError;
use serde_json::{Value, json};
use std::{path::Path, time::Instant};

// 48 separate 8 MiB writes. The low limit equals the uncompressed payload: a
// sort that retains every row also needs its input buffers and cannot fit. The
// same input must still stream, and its scan and exchange buffers can reach
// about 290 MiB on one Worker with four local drivers. Confirm both controls
// on the target before attributing a rejection to the original sort task.
const ROWS: usize = 98_304;
const WIDTH: usize = 4096;
const LOW: usize = ROWS * WIDTH;
const HIGH: usize = ROWS * WIDTH * 3;
const TABLE: &str = "ord_mem.fixture.samples";
fn query(limit: usize, ordered: bool) -> String {
    let suffix = if ordered { " ORDER BY payload" } else { "" };
    format!(
        "WITH SESSION task_concurrency = 1, distributed_sort = false, query_max_memory_per_node = '{limit}B' SELECT payload FROM {TABLE}{suffix}"
    )
}

// The sixth byte is x in every file. One hot partition must retain the
// original payload, even with four local drivers. Keep the output identical
// to the streaming control, and require the window value before projection.
fn partition_trial(limit: usize, window: bool) -> String {
    let source = if window {
        format!(
            "(SELECT payload, row_number() OVER (PARTITION BY substr(payload,6,1) ORDER BY payload) AS n FROM {TABLE}) w WHERE n>0"
        )
    } else {
        TABLE.to_owned()
    };
    format!(
        "WITH SESSION task_concurrency=4, query_max_memory_per_node='{limit}B' SELECT payload FROM {source}"
    )
}

#[derive(Default)]
pub(super) struct OrderedMemory(SqlIntentOwner);
impl Scenario for OrderedMemory {
    fn name(&self) -> &'static str {
        "query-memory/ordered-segments"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.memory")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(3)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "Original sort segments, prepared Task, query memory failure and recovery",
            ))
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let statements = [(LOW, false), (HIGH, true), (LOW, true), (LOW, false)]
            .map(|(limit, sort)| observed_statement(&query(limit, sort)));
        let windows = [
            (HIGH, false),
            (HIGH, true),
            (LOW, false),
            (LOW, true),
            (LOW, false),
        ]
        .map(|(limit, window)| observed_statement(&partition_trial(limit, window)));
        Ok(Some(self.0.freeze(
            statements.into_iter().chain(windows).collect(),
            &[],
            cluster_size,
            deadline,
        )?))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let warehouse = create_warehouse(context, "ordered-memory")?;
        let result = (|| -> Result<()> {
            create_catalog(&mut session, "ord_mem", &warehouse)?;
            session.execute("CREATE SCHEMA ord_mem.fixture")?;
            session.execute(format!("CREATE TABLE {TABLE} (payload VARCHAR)"))?;
            for start in (1..=ROWS).step_by(2048) {
                let last = start + 2047;
                let write=session.execute(format!("INSERT INTO {TABLE} SELECT rpad(lpad(CAST(i AS VARCHAR),5,'0'),{WIDTH},'x') FROM TABLE(sequence({start},{last})) t(i)"))?;
                sql::expect_update_count(&write, 2048)?;
            }
            for index in 0..9 {
                let baseline = resource_snapshot(context)?;
                let trial = run_trial(context, &mut session, self.0.take(index)?, index);
                with_cleanup(trial, await_resource_convergence(context, &baseline))?;
            }
            Ok(())
        })();
        with_cleanup(
            result,
            session
                .execute("DROP CATALOG IF EXISTS ord_mem")
                .map(|_| ())
                .context("drop sort memory catalog"),
        )
    }
}

fn verify_rows(result: &StatementResult, ordered: bool) -> Result<()> {
    check_payload_columns(&result.columns)?;
    ensure!(result.rows.len() == ROWS, "incomplete sort memory control");
    let mut seen = vec![false; ROWS];
    for (pos, row) in result.rows.iter().enumerate() {
        let [TrinoValue::Text(text)] = row.as_slice() else {
            anyhow::bail!("invalid payload row")
        };
        let id = text.get(..5).context("missing row id")?.parse::<usize>()?;
        ensure!(
            (1..=ROWS).contains(&id)
                && !seen[id - 1]
                && text.len() == WIDTH
                && text.as_bytes()[5..].iter().all(|&c| c == b'x'),
            "changed payload at {pos}"
        );
        ensure!(!ordered || id == pos + 1, "row {id} out of order at {pos}");
        seen[id - 1] = true;
    }
    Ok(())
}

fn run_trial(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    selected: SelectedStatement,
    index: usize,
) -> Result<()> {
    let deadline = context.deadline();
    let partitioned = matches!(index, 5 | 7);
    let sort = partitioned || matches!(index, 1 | 2);
    let healthy = !matches!(index, 2 | 7);
    let plan = session.execute(format!("EXPLAIN {}", selected.sql))?;
    let lines = plan
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Text(text)] => Ok(text.as_str()),
            _ => anyhow::bail!("invalid explain row"),
        })
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        lines
            .iter()
            .any(|line| line.to_ascii_uppercase().contains("SORT"))
            == sort,
        "unexpected sort plan {lines:?}"
    );
    if partitioned {
        ensure!(
            lines.iter().any(|line| line.contains("PartitionLanes")),
            "expected a partitioned sort: {lines:?}"
        );
    }
    let pending = session.submit(&selected.sql)?;
    let id = pending.query_id.clone();
    let cancel = pending.cancel_handle();
    let (pending, binding) = selected.arm_pending(context, pending, &selected.sql)?;
    let result = (|| -> Result<()> {
        let error = if healthy {
            let result = run_original_pending(session, pending, deadline)?;
            verify_rows(&result, sort && !partitioned)?;
            None
        } else {
            let actor = TrinoClient::new(
                context.trino_port(),
                context.sql_user(),
                deadline,
                &context
                    .scenario_root()
                    .join(format!("ordered-memory-pages-{index}")),
            )?;
            let observed = observe_zero_row_failure(
                &actor,
                &id,
                pending
                    .initial_next_uri
                    .clone()
                    .context("missing continuation")?,
            )?;
            write_artifact(
                context,
                &format!("ordered-memory-wire-{index}.json"),
                &observed,
            )?;
            Some(serde_json::from_value::<TrinoError>(
                observed["error"].clone(),
            )?)
        };
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(&binding, healthy, deadline)?;
        let mut evidence = json!({"query":id,"sql":selected.sql,"plan":lines,"terminal":terminal_json(&terminal),"rows":if healthy{ROWS}else{0}});
        let path = format!("ordered-memory-{index}.json");
        write_artifact(context, &path, &evidence)?;
        if let Some(error) = error {
            assert_query_memory_per_node_error(&error)?;
            assert_query_memory_per_node_terminal(&terminal, LOW as u64)?;
            check_limit_message(&terminal, &error)?;
            // The limit covers every Task of the Worker, so a scan beside the
            // sort can ask for the last bytes.
            ensure!(
                error.message.contains("Top Consumers: {SortOperator="),
                "the sort did not hold most of the exhausted limit: {}",
                error.message
            );
        } else {
            assert_healthy_terminal(&terminal)?;
        }
        if sort {
            evidence["segments"] = held_segments(
                context,
                &selected,
                &terminal,
                if partitioned { 4 } else { 1 },
            )?;
            write_artifact(context, &path, &evidence)?;
        }
        Ok(())
    })();
    let result = match result {
        Ok(()) => Ok(()),
        Err(primary) => with_cleanup(Err(primary), cancel.delete(deadline).map_err(Into::into)),
    };
    with_cleanup(
        result,
        context
            .handle()
            .drain_query_lifecycle_statement_binding(&binding, deadline),
    )
}

fn held_segments(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    terminal: &QueryLifecycleStructuredSnapshot,
    dop: u64,
) -> Result<Value> {
    let execution = terminal
        .execution_id
        .as_deref()
        .context("missing sort execution")?;
    let failed = match &terminal.failure_site {
        Some(
            QueryLifecycleFailureSite::Task { identity, .. }
            | QueryLifecycleFailureSite::TaskControl { identity },
        ) => Some(identity),
        _ if terminal.failure_fact.is_none() => None,
        _ => anyhow::bail!("sort memory refusal omitted the originating Task"),
    };
    let owner = context.handle();
    for worker in 0..owner.be_count() {
        let Some(binding) = owner.selected_execution_observation_binding(
            worker,
            ObservationAction::TaskProtocol.as_str(),
            &selected.token,
            None,
        )?
        else {
            continue;
        };
        let bound = binding.execution()?;
        let process = binding.process()?;
        ensure!(
            execution
                == format!(
                    "{}:{}:{}",
                    bound.query_id().high(),
                    bound.query_id().low(),
                    bound.attempt_id().get()
                ),
            "mismatched sort execution"
        );
        let log = owner.be_stdout_contents(worker, usize::MAX)?;
        let markers = records(&log, &[SORT_SEGMENTS_RETAINED, TASK_PREPARED_DOP]);
        if let Some(held) = markers
            .iter()
            .find(|e| e["marker"] == SORT_SEGMENTS_RETAINED && e["execution_id"] == execution)
        {
            let prepared = markers
                .iter()
                .find(|p| {
                    p["marker"] == TASK_PREPARED_DOP
                        && p["execution_id"] == execution
                        && p["task_key"] == held["task_key"]
                })
                .context("sort lacked a prepared Task on this Worker")?;
            ensure!(
                prepared["backend"] == process.to_string()
                    && num(prepared, "dop")? == dop
                    && held["task_key"].is_string()
                    && num(held, "segments")? >= 2
                    && num(held, "rows")? >= 2,
                "invalid sort retention event"
            );
            if let Some(task) = failed {
                ensure!(
                    task.worker_process_id() == process && task.query_execution_id() == bound,
                    "failure originated outside the Worker that retains the sort"
                );
            }
            return Ok(json!({"worker":worker,"prepared":prepared,"held":held}));
        }
    }
    anyhow::bail!("no multi-segment ownership in the original attempt")
}
