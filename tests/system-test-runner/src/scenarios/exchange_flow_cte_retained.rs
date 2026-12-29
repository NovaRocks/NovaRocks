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

//! Drive the original SQL self-join and hold a signed probe stream Unit. The
//! build receiver must exhaust its original input before the probe is released.

use super::*;
use crate::scenario::ScenarioFeatures;
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use crate::scenarios::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan;
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use novarocks_connector_api::connector::ENGINE_OUTPUT_POLICY;
use novarocks_execution_types::{StageId, TaskId, TaskIdentity};
use novarocks_observation_markers::{
    EXCHANGE_CTE_RETAINED, EXCHANGE_MULTICAST_DRIVER_ENQUEUED, EXCHANGE_QUERY_MEMORY_REFUSED,
    EXCHANGE_SNAPSHOT, ObservationAction, QUERY_MEMORY_RELEASED, TASK_PREPARED_DOP,
    TASK_TERMINAL_RETAINED,
};

const REQUIRED_BACKENDS: usize = 3;

const RETAINED_TABLE: &str = "retained_rows";
const PARTITIONS_PER_INSERT: i64 = 72;
// The authenticated fault actor owns 16 MiB and can hold both the old and
// new request buffers during growth. Each wide seed insert supplies about
// 6 MiB of rows before partitioning, even if one output takes all of them.
const WIDE_PROBE_SEED_PARTITIONS_PER_INSERT: i64 = 18;
const PARTITION_ROWS: i64 = 64;
const PAYLOAD_PREFIX: i64 = 512;
const PIPELINE_DOP: i32 = 2;
// A 64-row split supplies roughly 21 BIGINT keys (168 bytes) per
// destination; at three destinations the byte target is 85 bytes.
const PARTITIONING_BUFFER_BYTES: u64 = 256;
const TRANSPORT_TIMEOUT_MS: u64 = 10_000;
const LIMIT_PROBE_PREFIX: i64 = 4608;
const NARROW_PROBE_WINDOW_BYTES: u64 = 1024;
const NARROW_PROBE_SEND_BUFFER_BYTES: u64 = 8 * 1024;
// Each unblocked probe receiver accepts about 14 MiB of original wire data.
// Cover that build-gated prefix so an unheld control does not accumulate it
// in RetainedLane before the join can start consuming probe input.
const QUERY_LIMIT_WINDOW_BYTES: u64 = 15 * 1024 * 1024;
const QUERY_LIMIT_SEND_BUFFER_BYTES: u64 = 5 * 512 * 1024;
const QUERY_LIMIT_BACKEND_INDEX: usize = 2;
const HIGH_QUERY_MEMORY_LIMIT_PER_NODE: u64 = 128 * 1024 * 1024;
// The selected producer peaked below 19 MiB without a hold and reached
// 22 MiB with its probe held. Exercise refusal between those observed peaks.
const LOW_QUERY_MEMORY_LIMIT_PER_NODE: u64 = 20 * 1024 * 1024;

#[derive(Clone, Copy)]
enum Case {
    Progress,
    Cancel,
    QueryLimit,
}
impl Case {
    fn partition_count(self) -> i64 {
        match self {
            Self::Progress => 48,
            Self::Cancel | Self::QueryLimit => 2 * PARTITIONS_PER_INSERT,
        }
    }

    fn rows(self) -> i64 {
        self.partition_count() * PARTITION_ROWS
    }

    fn receive_window_bytes(self) -> u64 {
        match self {
            Self::Progress | Self::Cancel => NARROW_PROBE_WINDOW_BYTES,
            Self::QueryLimit => QUERY_LIMIT_WINDOW_BYTES,
        }
    }

    fn send_buffer_bytes(self) -> u64 {
        match self {
            Self::Progress | Self::Cancel => NARROW_PROBE_SEND_BUFFER_BYTES,
            Self::QueryLimit => QUERY_LIMIT_SEND_BUFFER_BYTES,
        }
    }

    fn pause_at_batches(self) -> u64 {
        match self {
            Self::Progress => 3,
            Self::QueryLimit => unreachable!("query limit uses the measured unheld backlog"),
            // Cancellation requires a subsequent observed nonterminal cleanup
            // turn. Reserve several complete split batches for that proof.
            Self::Cancel => 20,
        }
    }
}

struct RetainedCase {
    case: Case,
    intent: SqlIntentOwner,
}

pub(super) fn scenarios() -> impl Iterator<Item = Box<dyn Scenario>> {
    [Case::Progress, Case::Cancel, Case::QueryLimit]
        .into_iter()
        .map(|case| {
            Box::new(RetainedCase {
                case,
                intent: SqlIntentOwner::default(),
            }) as Box<dyn Scenario>
        })
}

impl Scenario for RetainedCase {
    fn features(&self) -> ScenarioFeatures {
        match self.case {
            Case::Progress => ScenarioFeatures::primary("cte"),
            Case::Cancel => ScenarioFeatures {
                primary: "cte",
                secondary: &["query.cancel"],
            },
            Case::QueryLimit => ScenarioFeatures::primary("query.memory"),
        }
    }

    fn name(&self) -> &'static str {
        match self.case {
            Case::Progress => "task-execution/cte-retained-branch-progress",
            Case::Cancel => "task-execution/cte-retained-cancel",
            Case::QueryLimit => "task-execution/cte-retained-query-limit",
        }
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "Task protocol and retained Exchange stages for the selected CTE statement",
            ))
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }

    fn validate_runner_inputs(&self, profile: LaunchProfile) -> Result<()> {
        ensure!(
            profile == LaunchProfile::FaultScenario,
            "retained CTE acceptance requires the authenticated fault-scenario profile"
        );
        Ok(())
    }

    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        let mut config = exchange_launch_config(self.case.receive_window_bytes())?;
        // An 8 KiB output threshold leaves room for the short held stream
        // and bounds the retained reader's intake during the longer hold.
        // QueryLimit's wider probe needs enough pending bytes to keep its
        // receivers fed while build completes. A held stream still fills
        // the probe threshold while build has its own output buffer.
        config.config_overlay.set(
            RoleTarget::AllBe,
            RoleFile::Config,
            "sink.max-buffer-size",
            format!("{}B", self.case.send_buffer_bytes()),
        );
        // The signed in-flight Unit must survive the actor's shorter
        // five-second hold.
        config.config_overlay.set(
            RoleTarget::AllBe,
            RoleFile::Sidecar,
            "novarocks.runtime.exchange-transport-timeout-ms",
            TRANSPORT_TIMEOUT_MS.to_string(),
        );
        config.config_overlay.set(
            RoleTarget::AllBe,
            RoleFile::Config,
            "driver.max-page-partitioning-buffer-size",
            format!("{PARTITIONING_BUFFER_BYTES}B"),
        );
        for index in 0..3 {
            let log_dir = work_log_dir(root, index);
            std::fs::create_dir_all(&log_dir)?;
            let path = log_dir.canonicalize()?.join("novarocks.log");
            config.config_overlay.set(
                RoleTarget::Be(index),
                RoleFile::Config,
                "log.path",
                path.to_string_lossy().into_owned(),
            );
            config
                .config_overlay
                .set(RoleTarget::Be(index), RoleFile::Log, "", "INFO");
            config.config_overlay.set(
                RoleTarget::Be(index),
                RoleFile::Log,
                "novarocks::query_memory",
                "DEBUG",
            );
        }
        Ok(config)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        ensure!(
            cluster_size == REQUIRED_BACKENDS,
            "retained CTE requires 1FE+3BE"
        );
        let observations: Vec<_> = (0..cluster_size)
            .flat_map(|index| {
                [
                    ObservationAction::TaskProtocol,
                    ObservationAction::ExchangeSnapshot,
                ]
                .map(|action| (index, action.as_str(), Some(1)))
            })
            .collect();
        let sqls = match self.case {
            Case::QueryLimit => vec![
                governed_sql(HIGH_QUERY_MEMORY_LIMIT_PER_NODE),
                governed_sql(HIGH_QUERY_MEMORY_LIMIT_PER_NODE),
                governed_sql(LOW_QUERY_MEMORY_LIMIT_PER_NODE),
            ],
            Case::Progress => vec![target_sql(self.case), independent_sql()],
            Case::Cancel => vec![target_sql(self.case)],
        };
        let specs = sqls
            .into_iter()
            .map(|sql| StatementSpec {
                sql,
                faults: vec![],
                observations: observations.clone(),
            })
            .collect();
        Ok(Some(self.intent.freeze(
            specs,
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        context.recheck_live_process_launch_identities()?;
        let fault = context.handle().rpc_exchange_fault(0)?;
        let baseline = resource_baseline(context)?;
        let configured_flow = await_flow_idle(context)?;
        retain(
            context,
            "cte-retained-effective-byte-geometry.json",
            &configured_flow,
        )?;
        ensure!(
            configured_flow.len() == context.handle().be_count()
                && configured_flow.iter().all(|snapshot| {
                    snapshot.receive_window_bytes == self.case.receive_window_bytes()
                        && snapshot.send_buffer_threshold_bytes == self.case.send_buffer_bytes()
                }),
            "actual Exchange byte geometry differs from the retained CTE fixture: {configured_flow:?}"
        );
        let _warehouse = seed_retained_table(context, self.case)?;
        await_resource_convergence(context, &baseline, "retained CTE private seed")?;

        let sql = target_sql(self.case);
        let plan = explain_retained(context, &sql, None)?;
        retain(context, "cte-retained-frozen-explain.json", &plan)?;
        let (build, probe) = retained_join(&plan, self.case)?;
        retain(
            context,
            "cte-retained-plan.json",
            &json!({"sql":sql,"plan":plan,"build":build,"probe":probe}),
        )?;

        if matches!(self.case, Case::Progress) {
            let read = explain_retained(context, &independent_sql(), None)?;
            retain(context, "cte-retained-independent-read-explain.json", &read)?;
        }

        let mut jobs = Vec::new();
        let result = (|| -> Result<()> {
            if matches!(self.case, Case::QueryLimit) {
                return self.run_limit(context, &fault, &build, &probe, &mut jobs);
            }
            capture(
                context,
                &fault,
                ExchangeFaultAction::HoldDataBeforeForward,
                Some(probe.node),
            )?;
            jobs.push(QueryJob::start(
                context,
                self.intent.take(0)?,
                cte_settings(),
            )?);
            let job = &mut jobs[0];
            let candidate = bind_retained_candidate(context, &fault, job, &probe)?;
            let backlog = await_backlog(context, &fault, &candidate, self.case.pause_at_batches())?;
            retain(context, "cte-retained-original-held-backlog.json", &backlog)?;

            match self.case {
                Case::Progress => {
                    let ends = await_build_ends(context, &fault, &candidate, &build)?;
                    retain(context, "cte-build-ends-before-probe-release.json", &ends)?;
                    short_query(context)?;
                    assert_held(&fault)?;
                    retain(
                        context,
                        "cte-retained-independent-query-before-release.json",
                        &json!({"actual": [17], "held_probe": fault.exchange_observation()}),
                    )?;
                    independent_progress(context, self.intent.take(1)?, job, &candidate, &fault)?;
                    fault.release_exchange();

                    let rows = job.finish_with_rows(context, Outcome::Rows, self.case.rows())?;
                    retain(context, "cte-retained-complete-rows.json", &rows)?;
                    await_flow_idle(context)?;
                    let probe_ends = branch_end_receipts(context, &candidate, &probe)?;
                    ensure!(
                        probe_ends.is_complete(),
                        "released probe did not independently deliver all exact Ends: {probe_ends:?}"
                    );
                    retain(context, "cte-probe-ends-after-release.json", &probe_ends)?;
                    coupled_control(context, self.case)?;
                }
                Case::Cancel => {
                    assert_held(&fault)?;
                    job.cancel()?;
                    let canceled =
                        job.finish_with_rows(context, Outcome::Cancelled, self.case.rows())?;
                    retain(
                        context,
                        "cte-retained-original-cancellation.json",
                        &canceled,
                    )?;
                    let original = await_fault_exit(context, &fault)?;
                    ensure!(
                        !original.released
                            && original.attempts.iter().any(|attempt| {
                                attempt.candidate.target == candidate.target
                                    && attempt.request_forwarded_at_millis.is_none()
                                    && attempt.peer_cancelled
                                    && attempt.stream_future_exited_at_millis.is_some()
                            }),
                        "the held probe RPC did not exit while its gate remained closed: {original:?}"
                    );
                    retain(context, "cte-retained-canceled-rpc-exit.json", &original)?;
                    verify_stopped_cleanup(
                        context,
                        &candidate,
                        &backlog.retained_lane,
                        "cte-retained-canceled-lane-cleanup.json",
                    )?;
                    verify_work_retired(
                        context,
                        &candidate,
                        backlog.retained_lane.backend,
                        "cte-retained-canceled-work.json",
                    )?;
                    short_query(context)?;
                }
                Case::QueryLimit => unreachable!("handled the three Work limit controls first"),
            }
            Ok(())
        })();

        fault.release_exchange();
        let mut cleanup = Ok(());
        for job in &mut jobs {
            cleanup = combine(cleanup, job.settle(context));
        }
        cleanup = combine(
            cleanup,
            await_fault_exit(context, &fault).and_then(|receipt| {
                retain(context, "cte-retained-final-fault-exit.json", &receipt)
            }),
        );
        cleanup = combine(
            cleanup,
            await_flow_idle(context)
                .and_then(|flow| retain(context, "cte-retained-final-exchange-idle.json", &flow)),
        );
        cleanup = combine(
            cleanup,
            await_resource_convergence(context, &baseline, self.name()),
        );
        combine(result, cleanup)
    }
}

fn independent_sql() -> String {
    format!(
        "SELECT k FROM {} WHERE k BETWEEN 1 AND 4 ORDER BY k",
        qualified_table(RETAINED_TABLE)
    )
}

// Take the original Task observations before submitting the independent read.
// Only the signed stream's endpoints are known to be waiting for this Unit.
fn held_tasks(
    context: &mut ScenarioContext,
    candidate: &ExchangeFaultCandidate,
) -> Result<BTreeMap<String, Vec<String>>> {
    let stream = candidate.target.stream();
    let marker = execution_marker(candidate);
    let mut held = BTreeMap::<String, Vec<String>>::new();
    for index in 0..context.handle().be_count() {
        let process = context.handle().worker_process_id(index)?;
        let log = context.handle().be_log_contents(index)?;
        for line in log.lines().filter(|line| {
            line.contains(TASK_PREPARED_DOP) && line.split_whitespace().any(|field| field == marker)
        }) {
            let stage = scalar::<u32>(line, "stage")?;
            let task = scalar::<u32>(line, "task")?;
            if [stream.source().task(), stream.destination()]
                .iter()
                .any(|id| {
                    id.worker_process_id() == process
                        && id.stage_id().get() == stage
                        && id.task_id().get() == task
                })
            {
                ensure!(
                    scalar::<String>(line, "backend")? == process.to_string(),
                    "held Task process differs from its signed endpoint"
                );
                held.entry(process.to_string())
                    .or_default()
                    .push(line.to_owned());
            }
        }
    }
    Ok(held)
}

fn finished_read_tasks(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
) -> Result<BTreeMap<String, Vec<String>>> {
    let mut finished = BTreeMap::<String, Vec<String>>::new();
    for index in 0..context.handle().be_count() {
        let Some(binding) = context.handle().selected_execution_observation_binding(
            index,
            ObservationAction::TaskProtocol.as_str(),
            &selected.token,
            Some(1),
        )?
        else {
            continue;
        };
        let process = binding.process()?;
        ensure!(
            context.handle().worker_process_id(index)? == process,
            "independent read ran on a different Worker generation"
        );
        let marker = format!(
            "execution_id={}:{}:{}",
            binding.query_id_hi, binding.query_id_lo, binding.attempt_id
        );
        let log = context.handle().be_log_contents(index)?;
        let mut prepared = BTreeMap::new();
        for line in log.lines().filter(|line| {
            (line.contains(TASK_PREPARED_DOP) || line.contains(TASK_TERMINAL_RETAINED))
                && line.split_whitespace().any(|field| field == marker)
        }) {
            ensure!(
                scalar::<String>(line, "backend")? == process.to_string(),
                "independent Task process differs from its binding"
            );
            let key = (scalar::<u32>(line, "stage")?, scalar::<u32>(line, "task")?);
            if line.contains(TASK_PREPARED_DOP) {
                prepared.insert(key, line);
            } else if scalar::<String>(line, "state")? == "FINISHED"
                && let Some(start) = prepared.remove(&key)
            {
                finished
                    .entry(process.to_string())
                    .or_default()
                    .extend([start.to_owned(), line.to_owned()]);
            }
        }
    }
    Ok(finished)
}

fn independent_progress(
    context: &mut ScenarioContext,
    selected: SelectedStatement,
    original: &QueryJob,
    candidate: &ExchangeFaultCandidate,
    fault: &RootReplyFaultControl,
) -> Result<()> {
    let deadline = context.deadline();
    let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    for setting in cte_settings() {
        session.execute(setting)?;
    }
    let held = held_tasks(context, candidate)?;
    assert_held(fault)?;
    ensure!(
        original.is_in_flight(),
        "original query finished before the independent read"
    );
    let before = fault.exchange_observation();
    let pending = session.submit(&selected.sql)?;
    let cancel = pending.cancel_handle();
    let client_id = pending.query_id.clone();
    let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
    let actual = session.run_pending(pending);
    let mut cleanup = if matches!(&actual, Ok(_) | Err(StatementFailure::Trino(_))) {
        Ok(())
    } else {
        cancel.delete(deadline).map_err(Into::into)
    };
    cleanup = combine(
        cleanup,
        context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, actual.is_ok(), deadline)
            .map(|_| ()),
    );
    cleanup = combine(
        cleanup,
        context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline),
    );
    let result = combine(actual.map_err(Into::into), cleanup)?;
    let rows = sql::integer_column(&result)?;
    let terminal = result
        .terminal_stats
        .as_ref()
        .context("independent read has no terminal page")?;
    let finished = finished_read_tasks(context, &selected)?;
    let shared: Vec<_> = held
        .keys()
        .filter(|process| finished.contains_key(*process))
        .collect();
    retain(
        context,
        "cte-retained-shared-worker-progress.json",
        &json!({
            "original_query_id": original.client_query_id, "held_tasks": held, "before": before,
            "sql": selected.sql, "query_id": client_id, "pages": result.pages, "rows": rows,
            "terminal_query_id": terminal.query_id, "terminal_stats": terminal.raw_stats,
            "finished_tasks": finished, "shared_workers": shared, "after": fault.exchange_observation()
        }),
    )?;
    ensure!(
        client_id != original.client_query_id
            && result.query_id == client_id
            && terminal.query_id == client_id
            && rows == [1, 2, 3, 4],
        "independent read returned unexpected query or seed rows: {result:?}"
    );
    ensure!(
        !shared.is_empty(),
        "independent read did not finish on a held Worker: {held:?} {finished:?}"
    );
    ensure!(
        original.is_in_flight(),
        "original query finished during the independent read"
    );
    assert_held(fault)
}

fn target_sql(case: Case) -> String {
    // Independent Rust-authored expected payloads include the exact key.
    let build_prefix = "z".repeat(PAYLOAD_PREFIX as usize);
    let wide_probe = matches!(case, Case::QueryLimit);
    let probe_column = if wide_probe { ", probe_payload" } else { "" };
    let probe_test = if wide_probe {
        let prefix = "p".repeat(LIMIT_PROBE_PREFIX as usize);
        format!(" AND p.probe_payload = ('{prefix}' || CAST(p.k AS VARCHAR))")
    } else {
        String::new()
    };
    let table = qualified_table(RETAINED_TABLE);
    format!(
        "WITH shared AS (SELECT k, payload{probe_column} FROM {table}) \
         SELECT CASE WHEN b.payload = ('{build_prefix}' || CAST(p.k AS VARCHAR)){probe_test} \
         THEN p.k ELSE -p.k END FROM shared p LEFT JOIN shared b ON p.k = b.k"
    )
}

fn governed_sql(limit: u64) -> String {
    format!(
        "WITH SESSION query_max_memory_per_node = '{limit}B' {}",
        target_sql(Case::QueryLimit)
    )
}

fn cte_settings() -> Vec<String> {
    let mut settings = settings(true, 120);
    settings.push(format!(
        "SET SESSION novarocks_pipeline_dop = {PIPELINE_DOP}"
    ));
    settings
}

fn seed_retained_table(
    context: &mut ScenarioContext,
    case: Case,
) -> Result<novarocks_cluster_harness::isolated_iceberg_rest::LocalWarehouseRestFixture> {
    let warehouse = create_warehouse(context, "cte-retained")?;
    let mut control =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    create_catalog(&mut control, CATALOG, &warehouse)?;
    control.execute(format!("CREATE SCHEMA {CATALOG}.{DATABASE}"))?;
    let table = qualified_table(RETAINED_TABLE);
    control.execute(format!(
        "CREATE TABLE {table} (k BIGINT NOT NULL, payload VARCHAR NOT NULL, probe_payload VARCHAR NOT NULL, p BIGINT NOT NULL) \
         WITH (partitioning = ARRAY['p'])"
    ))?;
    let (partitions_per_insert, probe_width) = if matches!(case, Case::QueryLimit) {
        (WIDE_PROBE_SEED_PARTITIONS_PER_INSERT, LIMIT_PROBE_PREFIX)
    } else {
        (PARTITIONS_PER_INSERT, 1)
    };
    for partition in (0..case.partition_count()).step_by(partitions_per_insert as usize) {
        let first = partition * PARTITION_ROWS + 1;
        let last =
            ((partition + partitions_per_insert).min(case.partition_count())) * PARTITION_ROWS;
        control.execute(format!(
            "INSERT INTO {table} \
             SELECT sequential_number, rpad('z', {PAYLOAD_PREFIX}, 'z') || CAST(sequential_number AS VARCHAR), \
             rpad('p', {probe_width}, 'p') || CAST(sequential_number AS VARCHAR), \
             (sequential_number - 1) / {PARTITION_ROWS} \
             FROM TABLE(sequence({first}, {last}))"
        ))?;
    }
    let files = file_geometry(&control.execute(format!(
        "SELECT content,file_path,file_format,record_count,file_size_in_bytes \
         FROM {CATALOG}.{DATABASE}.\"{RETAINED_TABLE}$files\" ORDER BY file_path"
    ))?)?;
    retain(context, "cte-retained-original-split-files.json", &files)?;
    ensure!(
        files.len() >= case.partition_count() as usize
            && files.iter().all(|(content, _, format, rows, bytes)| {
                *content == 0 && format == "PARQUET" && *rows > 0 && *bytes > 0
            })
            && files.iter().map(|(_, _, _, rows, _)| *rows).sum::<i64>() == case.rows(),
        "retained CTE fixture does not contain its declared independent scan splits"
    );
    Ok(warehouse)
}

fn explain_retained(
    context: &mut ScenarioContext,
    sql: &str,
    limit: Option<u64>,
) -> Result<ExplainedPlan> {
    let mut control =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    for setting in cte_settings() {
        control.execute(setting)?;
    }
    let limit = limit
        .map(|limit| format!(", query_max_memory_per_node = '{limit}B'"))
        .unwrap_or_default();
    let tree = plan_text(&control.execute(format!(
        "EXPLAIN WITH SESSION novarocks_explain_detail = 'VERBOSE'{limit} {sql}"
    ))?)?;
    let contract = plan_text(&control.execute(format!(
        "EXPLAIN WITH SESSION novarocks_explain_detail = 'CONTRACT'{limit} {sql}"
    ))?)?;
    ExplainedPlan::new(tree, contract)
}

fn edge_line(plan: &str, edge: u32) -> Result<&str> {
    plan.lines()
        .find(|line| line.trim_start().starts_with(&format!("edge{edge} kind=")))
        .context("missing original physical CTE edge")
}

fn source_projection_width(line: &str) -> Result<usize> {
    let (_, projected) = line
        .split_once(" projection=[")
        .context("missing edge projection")?;
    let (values, _) = projected
        .split_once(']')
        .context("unclosed edge projection")?;
    Ok(if values.is_empty() {
        0
    } else {
        values.split(',').count()
    })
}

fn retained_join(
    plan: &ExplainedPlan,
    case: Case,
) -> Result<(ExplainedReceiver, ExplainedReceiver)> {
    let mut retained = plan.contract.lines().filter(|line| {
        line.contains("kind=cte-multicast delivery=retained ") && line.contains(" destination={")
    });
    let selected = retained
        .next()
        .context("self-join has no retained probe edge")?;
    ensure!(
        retained.next().is_none(),
        "self-join selected several retained edges"
    );
    let (_, destination) = selected
        .split_once(" destination={")
        .expect("selected destination");
    let probe = receiver_contract_at(
        &plan.contract,
        number_after(destination, "fragment=f")?,
        number_after(destination, "node=n")?,
    )?;
    let label = "HASH JOIN (PARTITIONED,";
    ensure!(
        plan.physical_tree.contains(label) && plan.contract.contains(label),
        "the retained query needs the original partitioned hash join"
    );
    let (build_fragment, build_node) = build_receiver_input(&plan.contract)?;
    let build = receiver_contract_at(&plan.contract, build_fragment, build_node)?;
    let build_line = edge_line(&plan.contract, build.edge)?;
    ensure!(
        build_line.contains("kind=cte-multicast delivery=coupled ")
            && build.edge != probe.edge
            && build.source_fragment == probe.source_fragment
            && build.destination_fragment == probe.destination_fragment
            && (matches!(case, Case::QueryLimit)
                || source_projection_width(build_line)? > source_projection_width(selected)?),
        "the ordered inputs do not share a producer with a wider, coupled build: {build:?} {probe:?}"
    );
    Ok((build, probe))
}

fn bind_retained_candidate(
    context: &mut ScenarioContext,
    fault: &RootReplyFaultControl,
    job: &QueryJob,
    probe: &ExplainedReceiver,
) -> Result<ExchangeFaultCandidate> {
    let candidate = bind_candidate(context, fault, job, probe)?;
    let stream = candidate.target.stream();
    let source = stream.source().task();
    let destination = stream.destination();
    let original_execution = execution_marker(&candidate);
    let edge = novarocks_execution_types::ExchangeEdgeId::from_physical_ordinal(probe.edge)
        .context("frozen probe has no exchange edge identity")?;
    let original_destination_stage = format!(
        "destination_task={}/stage-{}/",
        destination.query_execution_id().query_id(),
        destination.stage_id()
    );
    let mut source_backend = None;
    for index in 0..context.handle().be_count() {
        if context.handle().worker_process_id(index)? == candidate.caller {
            source_backend = Some(index);
            break;
        }
    }
    let source_backend = source_backend.context("signed producer was absent from the BE roster")?;
    loop {
        context.remaining("bind the captured probe to the exact frozen CTE edge")?;
        capture_healthy(fault)?;
        let log = context.handle().be_log_contents(source_backend)?;
        for line in log.lines().filter(|line| {
            line.contains(EXCHANGE_MULTICAST_DRIVER_ENQUEUED)
                && line
                    .split_whitespace()
                    .any(|field| field == original_execution)
                && line.contains(&original_destination_stage)
        }) {
            if scalar::<u32>(line, "stage")? == source.stage_id().get()
                && scalar::<u32>(line, "task")? == source.task_id().get()
                && scalar::<i32>(line, "node_id")? == probe.node
                && scalar::<u32>(line, "edge_id")? == edge.get()
            {
                let digest = format!("{:x}", Sha256::digest(job.selected.token.as_bytes()));
                retain(
                    context,
                    &format!("cte-retained-exact-probe-{digest}.json"),
                    &line,
                )?;
                return Ok(candidate);
            }
        }
        thread::park_timeout(POLL);
    }
}

fn assert_held(fault: &RootReplyFaultControl) -> Result<()> {
    capture_healthy(fault)?;
    let state = fault.exchange_observation();
    ensure!(
        !state.released && state.active_target_streams > 0 && original_still_held(&state),
        "the exact probe Unit no longer has its requested hold: {state:?}"
    );
    Ok(())
}

#[derive(Debug, Serialize)]
struct RetainedLaneBacklog {
    backend: usize,
    source_stage: u32,
    source_task: u32,
    lane: i32,
    line: String,
}

#[derive(Debug, Serialize)]
struct Backlog {
    #[serde(flatten)]
    retained_lane: RetainedLaneBacklog,
    held: ExchangeFaultObservation,
    flow: Vec<FlowSnapshot>,
}
fn execution_marker(candidate: &ExchangeFaultCandidate) -> String {
    let execution = candidate
        .target
        .stream()
        .source()
        .task()
        .query_execution_id();
    format!(
        "execution_id={}:{}:{}",
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get()
    )
}

fn retained_lane_backlog(
    context: &mut ScenarioContext,
    candidate: &ExchangeFaultCandidate,
    minimum_batches: u64,
) -> Result<Option<RetainedLaneBacklog>> {
    let source = candidate.target.stream().source().task();
    let execution = execution_marker(candidate);
    let stage = source.stage_id().get();
    let task = source.task_id().get();
    for backend in 0..context.handle().be_count() {
        if context.handle().worker_process_id(backend)? != source.worker_process_id() {
            continue;
        }
        let log = context.handle().be_log_contents(backend)?;
        for line in log.lines().filter(|line| {
            line.contains(EXCHANGE_CTE_RETAINED)
                && line.split_whitespace().any(|field| field == execution)
                && line.contains("event=append ")
        }) {
            if scalar::<u32>(line, "source_stage")? == stage
                && scalar::<u32>(line, "source_task")? == task
                && scalar::<u64>(line, "queued_batches")? >= minimum_batches
            {
                return Ok(Some(RetainedLaneBacklog {
                    backend,
                    source_stage: stage,
                    source_task: task,
                    lane: scalar(line, "lane")?,
                    line: line.into(),
                }));
            }
        }
    }
    Ok(None)
}

fn await_backlog(
    context: &mut ScenarioContext,
    fault: &RootReplyFaultControl,
    candidate: &ExchangeFaultCandidate,
    minimum_batches: u64,
) -> Result<Backlog> {
    loop {
        context.remaining("wait for retained backlog while the exact probe remains paused")?;
        capture_healthy(fault)?;
        let held = fault.exchange_observation();
        if !held.released
            && held.active_target_streams > 0
            && original_still_held(&held)
            && let Some(retained_lane) = retained_lane_backlog(context, candidate, minimum_batches)?
            && let Some(flow) = flow_snapshots(context)?
            && flow[retained_lane.backend].calls != 0
        {
            assert_held(fault)?;
            return Ok(Backlog {
                retained_lane,
                held,
                flow,
            });
        }
        thread::park_timeout(POLL);
    }
}

#[derive(Debug, Default, Serialize)]
struct EndReceipts {
    sender_count: Option<usize>,
    source_dop: BTreeMap<String, usize>,
    destination_dop: BTreeMap<String, usize>,
    receipts: BTreeMap<String, BTreeMap<usize, String>>,
}
impl EndReceipts {
    fn is_complete(&self) -> bool {
        self.source_dop.len() >= 2
            && self.sender_count == Some(self.source_dop.len())
            && self.source_dop.values().any(|dop| *dop > 1)
            && self.destination_dop.len() >= 2
            && self.destination_dop.iter().all(|(task, dop)| {
                *dop > 0
                    && self
                        .receipts
                        .get(task)
                        .is_some_and(|drivers| drivers.keys().copied().eq(0..*dop))
            })
    }
}

fn branch_end_receipts(
    context: &mut ScenarioContext,
    candidate: &ExchangeFaultCandidate,
    receiver: &ExplainedReceiver,
) -> Result<EndReceipts> {
    let stream = candidate.target.stream();
    let source_stage = stream.source().task().stage_id().get();
    let destination_stage = stream.destination().stage_id().get();
    let marker = execution_marker(candidate);
    let mut receipts = EndReceipts::default();
    for backend in 0..context.handle().be_count() {
        let log = context.handle().be_log_contents(backend)?;
        for line in log.lines().filter(|line| {
            line.contains(TASK_PREPARED_DOP) && line.split_whitespace().any(|field| field == marker)
        }) {
            let stage: u32 = scalar(line, "stage")?;
            let tasks = if stage == source_stage {
                &mut receipts.source_dop
            } else if stage == destination_stage {
                &mut receipts.destination_dop
            } else {
                continue;
            };
            // The receiver reports the full Task identity. The local preparation
            // key alone does not identify its query or Worker process.
            let key = TaskIdentity::new(
                stream.source().task().query_execution_id(),
                StageId::new(stage)?,
                TaskId::new(scalar(line, "task")?)?,
                scalar(line, "backend")?,
            );
            tasks.insert(key.to_string(), scalar(line, "dop")?);
        }
        for line in log.lines().filter(|line| {
            line.contains(EXCHANGE_SNAPSHOT) && line.contains("event=source_finished ")
        }) {
            let task: String = scalar(line, "task_key")?;
            if !receipts.destination_dop.contains_key(&task)
                || scalar::<i32>(line, "node_id")? != receiver.node
            {
                continue;
            }
            let count: usize = scalar(line, "expected_senders")?;
            let finished: usize = number_after(line, "finished_senders: ")?;
            let queued: usize = number_after(line, "queued_units: ")?;
            ensure!(
                count > 0 && finished == count && queued == 0 && line.contains("canceled: false"),
                "the receiver did not exhaust its original sender roster and queue: {line}"
            );
            ensure!(
                receipts.sender_count.is_none_or(|old| old == count),
                "exhausted receivers disagree on the original sender roster"
            );
            receipts.sender_count = Some(count);
            let driver: usize = scalar(line, "driver_id")?;
            receipts
                .receipts
                .entry(task)
                .or_default()
                .insert(driver, line.into());
        }
    }
    Ok(receipts)
}

fn await_build_ends(
    context: &mut ScenarioContext,
    fault: &RootReplyFaultControl,
    candidate: &ExchangeFaultCandidate,
    build: &ExplainedReceiver,
) -> Result<EndReceipts> {
    loop {
        context.remaining("observe every exact build End while the probe is held")?;
        assert_held(fault)?;
        let receipts = branch_end_receipts(context, candidate, build)?;
        if receipts.is_complete() {
            assert_held(fault)?;
            return Ok(receipts);
        }
        thread::park_timeout(POLL);
    }
}

fn verify_stopped_cleanup(
    context: &mut ScenarioContext,
    candidate: &ExchangeFaultCandidate,
    backlog: &RetainedLaneBacklog,
    artifact: &str,
) -> Result<()> {
    let execution = execution_marker(candidate);
    let log = context.handle().be_log_contents(backlog.backend)?;
    let mut cleanup = Vec::new();
    let mut stopped_rows = None;
    let mut removed_at_rows = Vec::new();
    let mut final_rows = None;
    for line in log.lines().filter(|line| {
        line.contains(EXCHANGE_CTE_RETAINED)
            && line.split_whitespace().any(|field| field == execution)
    }) {
        if scalar::<u32>(line, "source_stage")? != backlog.source_stage
            || scalar::<u32>(line, "source_task")? != backlog.source_task
            || scalar::<i32>(line, "lane")? != backlog.lane
        {
            continue;
        }
        match scalar::<String>(line, "event")?.as_str() {
            "stopped" => stopped_rows = Some(scalar::<u128>(line, "published_rows")?),
            "cleanup" => {
                let queued: usize = scalar(line, "queued_batches")?;
                let removed: usize = scalar(line, "removed_batches")?;
                let published: u128 = scalar(line, "published_rows")?;
                let page_rows = ENGINE_OUTPUT_POLICY.max_rows.get() as usize;
                ensure!(
                    removed <= page_rows,
                    "one retained-lane cleanup removed {removed} batches with a page of {page_rows}"
                );
                if removed != 0 {
                    removed_at_rows.push(published);
                }
                if queued == 0
                    && scalar::<usize>(line, "directory_capacity")? == 0
                    && scalar::<usize>(line, "cursor_capacity")? == 0
                {
                    final_rows = Some(published);
                }
            }
            _ => continue,
        }
        cleanup.push(line);
    }
    retain(context, artifact, &cleanup)?;
    // These states refer to the same lane. Different drivers can append log
    // lines in either order, so chronology is not inferred from file order.
    let stopped_rows = stopped_rows.context("the paused producer lane did not observe stop")?;
    ensure!(
        removed_at_rows.contains(&stopped_rows) && final_rows.is_some(),
        "the paused producer lane did not observe stop, bounded cleanup and its actual empty state"
    );
    ensure!(
        final_rows == Some(stopped_rows),
        "the paused producer published new rows between stop and actual cleanup"
    );
    Ok(())
}

fn coupled_control(context: &mut ScenarioContext, case: Case) -> Result<()> {
    let rows = case.rows();
    let table = qualified_table(RETAINED_TABLE);
    let sql = format!(
        "WITH shared AS (SELECT k FROM {table}) \
         SELECT k FROM shared UNION ALL SELECT k + {rows} FROM shared"
    );
    let plan = explain_retained(context, &sql, None)?;
    retain(context, "cte-coupled-control-plan.json", &plan)?;
    ensure!(
        plan.contract
            .lines()
            .filter(|line| {
                line.contains("kind=cte-multicast delivery=coupled ")
                    && line.contains(" destination={")
            })
            .count()
            == 2
            && !plan
                .contract
                .contains("kind=cte-multicast delivery=retained "),
        "unblocked control did not stay on the original coupled CTE path"
    );
    let mut session =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    for setting in cte_settings() {
        session.execute(setting)?;
    }
    let mut actual = sql::integer_column(&session.execute(sql)?)?;
    actual.sort_unstable();
    ensure!(
        actual.iter().copied().eq(1..=2 * rows),
        "coupled control changed the complete independent row oracle"
    );
    retain(
        context,
        "cte-coupled-control-rows.json",
        &json!({"rows":actual.len()}),
    )
}

impl RetainedCase {
    fn run_limit(
        &self,
        context: &mut ScenarioContext,
        fault: &RootReplyFaultControl,
        build: &ExplainedReceiver,
        probe: &ExplainedReceiver,
        jobs: &mut Vec<QueryJob>,
    ) -> Result<()> {
        let body = target_sql(self.case);
        for (name, limit) in [
            ("high", HIGH_QUERY_MEMORY_LIMIT_PER_NODE),
            ("low", LOW_QUERY_MEMORY_LIMIT_PER_NODE),
        ] {
            let plan = explain_retained(context, &body, Some(limit))?;
            let (same_build, same_probe) = retained_join(&plan, self.case)?;
            retain(
                context,
                &format!("cte-retained-{name}-limit-plan.json"),
                &json!({"query_mem_limit":limit,"plan":plan,"build":same_build,"probe":same_probe}),
            )?;
            ensure!(
                same_build.edge == build.edge
                    && same_build.node == build.node
                    && same_probe.edge == probe.edge
                    && same_probe.node == probe.node,
                "changing the Query limit changed the frozen CTE input topology"
            );
        }

        // Observe the unheld query before arming a fault. Give both successful
        // controls enough headroom to finish across different driver schedules.
        jobs.push(QueryJob::start(
            context,
            self.intent.take(0)?,
            cte_settings(),
        )?);
        let rows = jobs[0].finish_with_rows(context, Outcome::Rows, self.case.rows())?;
        retain(context, "cte-retained-high-limit-unheld-result.json", &rows)?;
        let unheld = unheld_commitment(context, &jobs[0])?;
        let flow = await_flow_idle(context)?;
        ensure!(
            !flow.is_empty()
                && flow.iter().all(|snapshot| {
                    snapshot.receive_window_bytes == QUERY_LIMIT_WINDOW_BYTES
                        && snapshot.send_buffer_threshold_bytes == QUERY_LIMIT_SEND_BUFFER_BYTES
                }),
            "the actual Exchange byte geometry differs from the query limit fixture: {flow:?}"
        );
        retain(
            context,
            "cte-retained-high-limit-unheld-lanes.json",
            &json!({
                "max_retained_batches": unheld.max_queued,
                "retained_batches_per_worker": unheld.max_queued_by_worker,
                "receiver_window_bytes_per_instance": QUERY_LIMIT_WINDOW_BYTES,
                "sender_buffer_bytes_per_output": QUERY_LIMIT_SEND_BUFFER_BYTES,
                "retired_work": unheld.work,
            }),
        )?;
        ensure!(
            unheld.work.len() == context.handle().be_count()
                && unheld.work.iter().all(|sample| {
                    sample.limit == HIGH_QUERY_MEMORY_LIMIT_PER_NODE && sample.peak <= sample.limit
                }),
            "unheld control reported a different or exceeded per-node query memory limit"
        );

        // This fixture backend had the longest retained lane and highest
        // Query peak in the sampled held run. Its partitioned join received
        // nonempty probe input from its own producer.
        let backend = context
            .handle()
            .worker_process_id(QUERY_LIMIT_BACKEND_INDEX)?;
        let selected_probe = ExchangeFaultSelector {
            destination_node: Some(probe.node),
            source_worker_process_id: Some(backend),
            backend_index: Some(QUERY_LIMIT_BACKEND_INDEX),
            ..Default::default()
        };
        retain(
            context,
            "cte-retained-query-limit-selected-peer.json",
            &json!({
                "backend_index": QUERY_LIMIT_BACKEND_INDEX,
                "worker_process_id": backend.to_string(),
                "probe_receiver_node": probe.node,
                "receive_window_bytes": QUERY_LIMIT_WINDOW_BYTES,
                "send_buffer_threshold_bytes": QUERY_LIMIT_SEND_BUFFER_BYTES,
            }),
        )?;
        capture_selected(
            context,
            fault,
            ExchangeFaultAction::HoldDataBeforeForward,
            selected_probe,
        )?;
        jobs.push(QueryJob::start(
            context,
            self.intent.take(1)?,
            cte_settings(),
        )?);
        let unheld_on_producer = unheld
            .max_queued_by_worker
            .get(&QUERY_LIMIT_BACKEND_INDEX)
            .context("unheld control omitted retained batches on the selected Worker")?;
        let minimum_held_backlog = unheld_on_producer
            .checked_add(1)
            .context("unheld backlog cannot be exceeded in the evidence width")?;
        let high = bind_retained_candidate(context, fault, &jobs[1], probe)?;
        let high_backlog = await_backlog(context, fault, &high, minimum_held_backlog)?;
        retain(context, "cte-retained-high-limit-held.json", &high_backlog)?;
        assert_held(fault)?;
        fault.release_exchange();
        let rows = jobs[1].finish_with_rows(context, Outcome::Rows, self.case.rows())?;
        retain(
            context,
            "cte-retained-high-limit-complete-result.json",
            &rows,
        )?;
        await_fault_exit(context, fault)?;

        capture_selected(
            context,
            fault,
            ExchangeFaultAction::HoldDataBeforeForward,
            selected_probe,
        )?;
        jobs.push(QueryJob::start(
            context,
            self.intent.take(2)?,
            cte_settings(),
        )?);
        let low = bind_retained_candidate(context, fault, &jobs[2], probe)?;
        let held_producer = low.target.stream().source().task();
        // The exact producer can reach its memory limit between observer
        // polls. Use its terminal fact and the original unforwarded RPC exit
        // before reading the retained lane history.
        let failed = jobs[2].finish_with_rows(
            context,
            Outcome::QueryMemoryLimitPerNode(
                LOW_QUERY_MEMORY_LIMIT_PER_NODE,
                held_producer,
                "cte-retained-original-query-memory-limit-per-node.json",
            ),
            self.case.rows(),
        )?;
        retain(
            context,
            "cte-retained-low-limit-original-trino-error.json",
            &failed,
        )?;
        let original = await_fault_exit(context, fault)?;
        ensure!(
            !original.released
                && original.attempts.iter().any(|attempt| {
                    attempt.candidate.target == low.target
                        && attempt.request_forwarded_at_millis.is_none()
                        && attempt.peer_cancelled
                        && attempt.stream_future_exited_at_millis.is_some()
                }),
            "low per-node query memory limit did not exit its original held exchange stream"
        );
        retain(
            context,
            "cte-retained-low-limit-original-rpc-exit.json",
            &original,
        )?;
        let low_backlog = retained_lane_backlog(context, &low, minimum_held_backlog)?
            .context("the refused producer did not retain more batches than the unheld control")?;
        retain(
            context,
            "cte-retained-low-limit-held-backlog.json",
            &low_backlog,
        )?;
        verify_stopped_cleanup(
            context,
            &low,
            &low_backlog,
            "cte-retained-low-limit-lane-cleanup.json",
        )?;
        let retirement = verify_work_retired(
            context,
            &low,
            low_backlog.backend,
            "cte-retained-low-limit-work-retired.json",
        )?;
        // Every Task in this attempt on this Worker shares the Query limit
        // and attempt failure slot. Retained backing can cause a refusal in a
        // sibling driver, even when no ingress publication was refused.
        let ingress_witness = retain_ingress_publication_refusal(
            context,
            &low,
            &failed["query_memory_limit_per_node"],
            &retirement,
        )?;
        retain(
            context,
            "cte-retained-low-limit-work-ownership.json",
            &json!({
                "held_producer": {
                    "query_id": held_producer.query_execution_id().query_id().to_string(),
                    "attempt_id": held_producer.query_execution_id().attempt_id().get(),
                    "worker_process_id": held_producer.worker_process_id().to_string(),
                    "stage": held_producer.stage_id().get(),
                    "task": held_producer.task_id().get(),
                },
                "original_failure": failed["query_memory_limit_per_node"],
                "retired_work": retirement,
                "matched_ingress_publication": ingress_witness,
            }),
        )?;
        short_query(context)?;
        Ok(())
    }
}

struct UnheldCommitment {
    max_queued: u64,
    max_queued_by_worker: BTreeMap<usize, u64>,
    work: Vec<WorkRetirement>,
}

/// The scoped statement binding remains available after the query exits.
fn unheld_commitment(context: &mut ScenarioContext, job: &QueryJob) -> Result<UnheldCommitment> {
    let mut max_queued_by_worker = BTreeMap::<usize, u64>::new();
    let mut work = Vec::new();
    for index in 0..context.handle().be_count() {
        let Some(binding) = context.handle().selected_execution_observation_binding(
            index,
            ObservationAction::ExchangeSnapshot.as_str(),
            &job.selected.token,
            Some(1),
        )?
        else {
            continue;
        };
        let execution = format!(
            "execution_id={}:{}:{}",
            binding.query_id_hi, binding.query_id_lo, binding.attempt_id,
        );
        let log = context.handle().be_log_contents(index)?;
        for line in log.lines().filter(|line| {
            line.contains(EXCHANGE_CTE_RETAINED)
                && line.split_whitespace().any(|field| field == execution)
                && line.contains("event=append ")
        }) {
            let queued: u64 = scalar(line, "queued_batches")?;
            let maximum = max_queued_by_worker.entry(index).or_default();
            *maximum = (*maximum).max(queued);
        }
        work.push(read_work_retirement(context, binding.execution()?, index)?);
    }
    let max_queued = max_queued_by_worker
        .values()
        .copied()
        .max()
        .context("no retained composition observation from the unheld control")?;
    Ok(UnheldCommitment {
        max_queued,
        max_queued_by_worker,
        work,
    })
}

fn retain_ingress_publication_refusal(
    context: &mut ScenarioContext,
    candidate: &ExchangeFaultCandidate,
    terminal: &Value,
    retirement: &WorkRetirement,
) -> Result<Option<String>> {
    let execution = execution_marker(candidate);
    let log = context.handle().be_log_contents(retirement.backend)?;
    let stage = terminal["stage"]
        .as_u64()
        .context("per-node query memory failure stage")?;
    let task = terminal["task"]
        .as_u64()
        .context("per-node query memory failure Task")?;
    let limit = terminal["limit_bytes"]
        .as_u64()
        .context("per-node query memory limit")?;
    for line in log.lines().filter(|line| {
        line.contains(EXCHANGE_SNAPSHOT)
            && line
                .split_whitespace()
                .any(|field| field.strip_prefix("event=") == Some(EXCHANGE_QUERY_MEMORY_REFUSED))
            && line.split_whitespace().any(|field| field == execution)
    }) {
        if scalar::<u64>(line, "destination_stage").ok() == Some(stage)
            && scalar::<u64>(line, "destination_task").ok() == Some(task)
            && scalar::<u64>(line, "query_generation").ok() == Some(retirement.query_generation)
            && scalar::<u64>(line, "query_memory_limit_per_node").ok() == Some(limit)
        {
            check_ingress_memory_request(line, terminal)?;
            retain(
                context,
                "cte-retained-low-limit-publication-boundary.json",
                &line,
            )?;
            return Ok(Some(line.to_owned()));
        }
    }
    Ok(None)
}

fn check_ingress_memory_request(line: &str, terminal: &Value) -> Result<()> {
    let allocated = terminal["allocated_bytes"]
        .as_i64()
        .context("signed per-node query memory allocation")?;
    let requested = terminal["requested"]
        .as_u64()
        .context("per-node query memory request")?;
    let growth = if line
        .split_whitespace()
        .any(|field| field.starts_with("required_growth="))
    {
        Some(scalar::<u64>(line, "required_growth")?)
    } else {
        None
    };
    ensure!(
        scalar::<i64>(line, "allocated")? == allocated
            && scalar::<u64>(line, "requested")? == requested
            && growth == terminal["required_growth"].as_u64(),
        "Exchange refusal differs from the original Task failure: {line}, {terminal}"
    );
    Ok(())
}

#[derive(Serialize)]
struct WorkRetirement {
    backend: usize,
    query_generation: u64,
    committed: u64,
    peak: u64,
    limit: u64,
    line: String,
}

fn verify_work_retired(
    context: &mut ScenarioContext,
    candidate: &ExchangeFaultCandidate,
    backend: usize,
    artifact: &str,
) -> Result<WorkRetirement> {
    let producer = candidate.target.stream().source().task();
    ensure!(
        context.handle().worker_process_id(backend)? == producer.worker_process_id(),
        "retirement probe does not address the held producer's original BE"
    );
    let retirement = read_work_retirement(context, producer.query_execution_id(), backend)?;
    retain(context, artifact, &retirement)?;
    Ok(retirement)
}

fn read_work_retirement(
    context: &mut ScenarioContext,
    execution: novarocks_execution_types::QueryExecutionId,
    backend: usize,
) -> Result<WorkRetirement> {
    let query = format!("query={}", execution.query_id());
    let attempt = format!("attempt={}", execution.attempt_id().get());
    let process = format!("backend={}", context.handle().worker_process_id(backend)?);
    let path = work_log_dir(context.scenario_root(), backend).join("novarocks.log");
    loop {
        context.remaining("observe original Work retirement on the paused producer's BE")?;
        let log = std::fs::read_to_string(&path)
            .with_context(|| format!("read the original BE retirement log {}", path.display()))?;
        for line in log
            .lines()
            .filter(|line| line.contains(QUERY_MEMORY_RELEASED))
        {
            let fields = line.split_whitespace();
            let actual = [&query, &attempt, &process]
                .iter()
                .all(|field| fields.clone().any(|actual| actual == field.as_str()));
            if actual {
                let query_generation: u64 = scalar(line, "query_generation")?;
                let committed: u64 = scalar(line, "accounted_bytes")?;
                let peak: u64 = scalar(line, "peak_bytes")?;
                let limit: u64 = scalar(line, "limit_bytes")?;
                ensure!(
                    query_generation > 0 && limit > 0 && committed <= peak,
                    "original Work retirement has inconsistent commitment: {line}"
                );
                return Ok(WorkRetirement {
                    backend,
                    query_generation,
                    committed,
                    peak,
                    limit,
                    line: line.into(),
                });
            }
        }
        thread::park_timeout(POLL);
    }
}

fn work_log_dir(root: &Path, backend: usize) -> std::path::PathBuf {
    root.join(format!("cte-retained-be-{backend}-server-log"))
}

#[cfg(test)]
#[path = "exchange_flow_cte_retained/tests.rs"]
mod tests;
