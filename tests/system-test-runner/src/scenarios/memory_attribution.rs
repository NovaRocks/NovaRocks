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

//! Functional execution observation and cancellation on independent processes.
use crate::actors::sql::{self, SqlSession, StatementFailure, StatementResult};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioObservation};
use crate::scenarios::sql_execution_controls::{
    MemorySchedule, SelectedStatement, SqlIntentOwner, StatementSpec,
};
use crate::scenarios::{query_lifecycle, task_evidence};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{QueryExecutionResourceSnapshot, TestClusterOwner};
use novarocks_dev_controls::{
    QueryLifecycleFaultKind,
    memory::{MemoryPoint, TaskHold},
};
use novarocks_functions::{MAX_UNOBSERVED_KERNEL_WORK, RegexpPhase};
use novarocks_observation_markers::{
    ObservationAction, REGEXP_BACKTRACK_BEFORE_FLUSH, REGEXP_BACKTRACK_FLUSH_REFUSED,
    REGEXP_BACKTRACK_STOPPED, REGEXP_COMPILE_BEFORE_FLUSH, REGEXP_COMPILE_FLUSH_REFUSED,
    REGEXP_COMPILE_STOPPED, REGEXP_SEARCH_BEFORE_FLUSH, REGEXP_SEARCH_FLUSH_REFUSED,
    REGEXP_SEARCH_STOPPED, TASK_PREPARED_DOP, TASK_TERMINAL_RETAINED,
};
use novarocks_test_trino_client::{CancelHandle, PendingStatement, StatementDetailView};
use std::{
    collections::BTreeSet,
    fs,
    path::Path,
    sync::Mutex,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
const WORKERS: usize = 3;
const OBSERVATION_QUERIES: [&str; 2] = [
    "SELECT v FROM (SELECT 1 AS v UNION ALL SELECT 2) t ORDER BY v",
    "SELECT SUM(i) FROM TABLE(sequence(1, 1000)) AS t(i)",
];
const CANCELLATION_QUERY: &str = "SELECT v FROM (SELECT 17 AS v UNION ALL SELECT 19) t ORDER BY v";
const HOLD: &str = QueryLifecycleFaultKind::TaskMemoryHold.as_str();
// Hold an actual search boundary before the ordinary cooperative checkpoint.
const REGEXP_CANCELLATION_QUERY: &str = "SELECT sum(regexp_count(rpad('', 262144, CASE WHEN i <= BIGINT '64' THEN 'a' ELSE 'b' END), 'a+a+a+a+a+a+z')) FROM TABLE(sequence(1, 128)) AS t(i)";

#[derive(Clone, Copy)]
struct RegexpCase {
    name: &'static str,
    sql: &'static str,
    phase: RegexpPhase,
    start: usize,
}

// Each like/split query uses one sequence row to keep the pattern dynamic
// and the batch memo cold.
// A search that reaches the long tail of the split has already emitted its
// first field into the open row. No other row can reach the client.
const REGEXP_CASES: [RegexpCase; 9] = [
    RegexpCase {
        name: "regexp",
        sql: REGEXP_CANCELLATION_QUERY,
        phase: RegexpPhase::Search,
        start: 0,
    },
    RegexpCase {
        name: "like-compile",
        sql: "SELECT regexp_like(CAST(i AS varchar), rpad('', 1024, CAST(i AS varchar))) FROM TABLE(sequence(1, 1)) AS t(i)",
        phase: RegexpPhase::Compile,
        start: 0,
    },
    RegexpCase {
        name: "like-search",
        sql: "SELECT regexp_like(rpad('', 4096, CAST(i AS varchar)), CASE WHEN i = 1 THEN 'z' ELSE 'y' END) FROM TABLE(sequence(1, 1)) AS t(i)",
        phase: RegexpPhase::Search,
        start: 0,
    },
    RegexpCase {
        name: "split-compile",
        sql: "SELECT regexp_split(CAST(i AS varchar), rpad('', 1024, CAST(i AS varchar))) FROM TABLE(sequence(1, 1)) AS t(i)",
        phase: RegexpPhase::Compile,
        start: 0,
    },
    RegexpCase {
        name: "split-search",
        sql: "SELECT regexp_split(rpad('first-long-field,', 4096, CAST(i AS varchar)), CASE WHEN i = 1 THEN ',' ELSE ';' END) FROM TABLE(sequence(1, 1)) AS t(i)",
        phase: RegexpPhase::Search,
        start: "first-long-field,".len(),
    },
    // A lookahead forces the extended compiler. The counted alternatives
    // produce bounded failures even if the test hold is not installed.
    RegexpCase {
        name: "like-joni-compile",
        sql: "SELECT regexp_like(CAST(i AS varchar), rpad('(?=1)', 1024, CAST(i AS varchar))) FROM TABLE(sequence(1, 1)) AS t(i)",
        phase: RegexpPhase::Compile,
        start: 0,
    },
    RegexpCase {
        name: "split-joni-compile",
        sql: "SELECT regexp_split(CAST(i AS varchar), rpad('(?=1)', 1024, CAST(i AS varchar))) FROM TABLE(sequence(1, 1)) AS t(i)",
        phase: RegexpPhase::Compile,
        start: 0,
    },
    RegexpCase {
        name: "like-backtrack",
        sql: "SELECT regexp_like(rpad('', 16, CAST(i AS varchar)), CASE WHEN i = 1 THEN '(?:1|11){1,16}z' ELSE 'z' END) FROM TABLE(sequence(1, 1)) AS t(i)",
        phase: RegexpPhase::Backtrack,
        start: 0,
    },
    RegexpCase {
        name: "split-backtrack",
        sql: "SELECT regexp_split(rpad('first-long-field,', 33, CAST(i AS varchar)), CASE WHEN i = 1 THEN ',|(?:1|11){1,16}z' ELSE 'z' END) FROM TABLE(sequence(1, 1)) AS t(i)",
        phase: RegexpPhase::Backtrack,
        start: 0,
    },
];

fn regexp_markers(phase: RegexpPhase) -> (&'static str, &'static str, &'static str) {
    match phase {
        RegexpPhase::Compile => (
            REGEXP_COMPILE_BEFORE_FLUSH,
            REGEXP_COMPILE_FLUSH_REFUSED,
            REGEXP_COMPILE_STOPPED,
        ),
        RegexpPhase::Search => (
            REGEXP_SEARCH_BEFORE_FLUSH,
            REGEXP_SEARCH_FLUSH_REFUSED,
            REGEXP_SEARCH_STOPPED,
        ),
        RegexpPhase::Backtrack => (
            REGEXP_BACKTRACK_BEFORE_FLUSH,
            REGEXP_BACKTRACK_FLUSH_REFUSED,
            REGEXP_BACKTRACK_STOPPED,
        ),
    }
}

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![Box::new(ObservationFamilies::default())]
}
#[derive(Default)]
struct ObservationFamilies {
    intent: SqlIntentOwner,
}
impl Scenario for ObservationFamilies {
    fn memory_trial_inputs(&self) -> Result<Vec<(&'static str, u64)>> {
        // These queries run serially. The original count batch is the
        // largest input, including the single-row compile and search cases.
        Ok(vec![("regexp input", 128 * 262144)])
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.memory")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize the original statement memory attribution observations",
            ))
    }
    fn name(&self) -> &'static str {
        "memory-attribution/observation-families"
    }
    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let statements = OBSERVATION_QUERIES
            .into_iter()
            .chain([CANCELLATION_QUERY])
            .chain(REGEXP_CASES.map(|case| case.sql))
            .map(|sql| StatementSpec {
                sql: sql.into(),
                faults: vec![],
                observations: (0..cluster_size)
                    .map(|index| {
                        (
                            index,
                            novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                            None,
                        )
                    })
                    .collect(),
            })
            .collect();
        let mut schedule = MemorySchedule::default();
        let regexp_points = REGEXP_CASES.map(|case| match case.phase {
            RegexpPhase::Compile => MemoryPoint::BeforeCompileFlush,
            RegexpPhase::Search | RegexpPhase::Backtrack => MemoryPoint::BeforeSearchFlush,
        });
        for (index, point) in std::iter::once(MemoryPoint::AcceptedRoot)
            .chain(regexp_points)
            .enumerate()
        {
            for backend in 0..cluster_size {
                schedule.tasks.insert(
                    (OBSERVATION_QUERIES.len() + index, backend),
                    TaskHold {
                        point,
                        reserve_bytes: 0,
                    },
                );
            }
        }
        Ok(Some(self.intent.freeze_memory(
            statements,
            &schedule,
            None,
            cluster_size,
            deadline,
        )?))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == WORKERS,
            "execution observation requires 1FE+3BE"
        );
        let ids = context.process_ids();
        ensure!(
            ids.backends.iter().copied().collect::<BTreeSet<_>>().len() == 3,
            "backend observation must come from three independent processes"
        );
        let baseline = query_lifecycle::resource_snapshot(context)?;
        crate::scenarios::warm_memory(
            context,
            "TABLE(sequence(1, 1000))",
            "sequential_number",
            1000,
        )?;
        let pool_baseline = memory_pools(context)?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        for (ordinal, (sql, expected)) in [
            (OBSERVATION_QUERIES[0], vec![1, 2]),
            (OBSERVATION_QUERIES[1], vec![500500]),
        ]
        .into_iter()
        .enumerate()
        {
            let selected = self.intent.take(ordinal)?;
            let pending = session.submit(sql)?;
            let cancel = pending.cancel_handle();
            let (pending, observation) = selected.arm_pending(context, pending, sql)?;
            let result = session.run_pending(pending);
            let nonterminal_client_failure =
                matches!(&result, Err(error) if !matches!(error, StatementFailure::Trino(_)));
            let primary = (|| -> Result<()> {
                let rows =
                    sql::integer_column(&result.context("execute distributed observation query")?)?;
                ensure!(
                    rows == expected,
                    "observation workload returned unexpected rows: {rows:?}"
                );
                let deadline = context.deadline();
                let terminal = context
                    .handle()
                    .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
                task_evidence::assert_query_completed_across_boundary(
                    context,
                    &terminal,
                    "execution observation workload",
                )?;
                Ok(())
            })();
            let mut cleanup = if nonterminal_client_failure {
                cancel
                    .delete(context.deadline())
                    .map_err(anyhow::Error::from)
            } else {
                Ok(())
            };
            let deadline = context.deadline();
            let binding = context
                .handle()
                .drain_query_lifecycle_statement_binding(&observation, deadline);
            cleanup = combine(cleanup, binding);
            combine(primary, cleanup)?;
        }
        query_lifecycle::await_resource_convergence(context, &baseline)?;
        let pool_after_queries = await_pool_idle(context, &pool_baseline)?;
        let ordinary = cancel_active(
            context,
            &self.intent.take(OBSERVATION_QUERIES.len())?,
            &baseline,
            &pool_baseline,
            None,
        )?;
        let pool_after_ordinary = await_pool_idle(context, &pool_baseline)?;
        let mut regexp = serde_json::Map::new();
        for (index, case) in REGEXP_CASES.into_iter().enumerate() {
            let mut record = cancel_active(
                context,
                &self.intent.take(OBSERVATION_QUERIES.len() + 1 + index)?,
                &baseline,
                &pool_baseline,
                Some(case),
            )
            .with_context(|| format!("cancel {}", case.name))?;
            record["pools_after_exit"] =
                serde_json::to_value(await_pool_idle(context, &pool_baseline)?)?;
            let health = session.execute(OBSERVATION_QUERIES[1])?;
            ensure!(
                sql::single_integer(&health)? == 500500,
                "unhealthy cluster after {}",
                case.name
            );
            query_lifecycle::await_resource_convergence(context, &baseline)?;
            record["health_query"] = health.query_id.into();
            regexp.insert(case.name.to_owned(), record);
        }
        let pool_after = await_pool_idle(context, &pool_baseline)?;
        let transport_bytes = (0..context.handle().be_count())
            .map(|backend| {
                let sample = context.handle().worker_metrics_text(backend)?;
                fs::write(
                    context
                        .scenario_root()
                        .join(format!("be-{backend}-memory-observation.prom")),
                    &sample,
                )?;
                let read_gauge = |name: &str| -> Result<i64> {
                    sample
                        .lines()
                        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
                        .with_context(|| format!("BE[{backend}] missing original gauge {name}"))?
                        .parse()
                        .with_context(|| format!("BE[{backend}] invalid original gauge {name}"))
                };
                ensure!(
                    read_gauge("novarocks_rpc_transport_attribution_covered")? == 1,
                    "BE[{backend}] did not bind the RPC transport observation"
                );
                read_gauge("novarocks_rpc_transport_attributed_bytes")
            })
            .collect::<Result<Vec<_>>>()?;
        fs::write(
            context.scenario_root().join("memory-attribution.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "schema_version": 9,
                "worker_process_ids": ids.backends,
                "functional_native_observation": true,
                "active_cancellation_observed": true,
                "reader_joined": true,
                "during_query": ordinary["during_query"],
                "after_cancel": ordinary["after_cancel"],
                "regexp_cancellation": regexp,
                "pools_before_queries": pool_baseline,
                "pools_after_queries": pool_after_queries,
                "pools_during_cancellation": ordinary["pools_during_cancellation"],
                "ordinary_cancellation": ordinary,
                "pools_after_ordinary_cancel": pool_after_ordinary,
                "pools_after_exit": pool_after,
                "native_transport_tagged_bytes_after_exit": transport_bytes,
            }))?,
        )?;
        context.action("verified distributed rows, original Boundary evidence and active Trino cancellation with actual reader exit and resource convergence on independent backends");
        Ok(())
    }
}

#[derive(Debug, serde::Serialize)]
struct MemoryPoolReading {
    query_contexts: i64,
    accounted_bytes: i64,
    residual_bytes: i64,
}

fn memory_pools(context: &mut ScenarioContext) -> Result<Vec<MemoryPoolReading>> {
    (0..context.handle().be_count())
        .map(|backend| {
            let sample = context.handle().worker_metrics_text(backend)?;
            let read = |metric: &str| -> Result<i64> {
                sample
                    .lines()
                    .find_map(|line| line.strip_prefix(metric)?.strip_prefix(' '))
                    .with_context(|| format!("BE[{backend}] missing memory gauge {metric}"))?
                    .parse()
                    .with_context(|| format!("BE[{backend}] invalid memory gauge {metric}"))
            };
            Ok(MemoryPoolReading {
                query_contexts: read("novarocks_memory_query_contexts")?,
                accounted_bytes: read("novarocks_memory_pool_accounted_bytes")?,
                residual_bytes: read("novarocks_memory_pool_residual_bytes")?,
            })
        })
        .collect()
}

fn await_pool_idle(
    context: &mut ScenarioContext,
    baseline: &[MemoryPoolReading],
) -> Result<Vec<MemoryPoolReading>> {
    loop {
        let current = memory_pools(context)?;
        if current.iter().zip(baseline).all(|(now, before)| {
            now.query_contexts == before.query_contexts
                && now.accounted_bytes == before.accounted_bytes
                && now.residual_bytes == before.residual_bytes
        }) {
            return Ok(current);
        }
        let remaining = context.remaining(&format!(
            "release actual pool backing {current:?} to the idle baseline {baseline:?}"
        ))?;
        thread::sleep(remaining.min(Duration::from_millis(50)));
    }
}

struct Arrival {
    backend: usize,
    worker_process_id: String,
    execution: String,
    regexp: Option<(RegexpPhase, String, usize)>,
}

fn cancel_active(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    baseline: &QueryExecutionResourceSnapshot,
    pool_baseline: &[MemoryPoolReading],
    regexp: Option<RegexpCase>,
) -> Result<serde_json::Value> {
    let deadline = context.deadline();
    let session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    let pending = session.submit(&selected.sql)?;
    let detail = pending.submission_observation().detail.cloned();
    let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
    let result = (|| -> Result<_> {
        let mut actor = CancellationQuery::start_pending(pending, deadline)?;
        let activity = (|| -> Result<_> {
            let arrival = await_arrival(context, selected, &actor, regexp)?;
            let during = query_lifecycle::resource_snapshot(context)?;
            let pools = memory_pools(context)?;
            let backend = arrival.backend;
            ensure!(
                during != *baseline
                    && pools[backend].query_contexts > pool_baseline[backend].query_contexts
                    && !actor.is_finished(),
                "selected Task lacks a live memory context and reader"
            );
            context.paired_work(regexp.map_or("cancel", |case| case.name), || {
                ensure!(
                    !actor.is_finished(),
                    "cancellation target finished before paired release"
                );
                Ok(())
            })?;
            Ok((arrival, during, pools))
        })();
        // Only the original continuation's DELETE can release the live hold here.
        let early = actor.is_finished().then(|| actor.join());
        let actual_terminal = matches!(
            &early,
            Some(Ok(ReaderOutcome {
                result: Ok(_) | Err(StatementFailure::Trino(_)),
                ..
            }))
        );
        let cancelled = if actual_terminal {
            Err(anyhow::anyhow!(
                "reader reached a terminal before cancellation"
            ))
        } else {
            actor.cancel.delete(deadline).map_err(anyhow::Error::from)
        };
        let shutdown = if !actual_terminal && cancelled.is_err() {
            context.shutdown()
        } else {
            Ok(())
        };
        let reader = early.unwrap_or_else(|| actor.join());
        let rows_before_error = reader.as_ref().ok().map(|outcome| outcome.rows);
        let read = match reader {
            Ok(ReaderOutcome {
                result: Err(error),
                rows,
            }) => sql::expect_error(&error, 3, "USER_CANCELED")
                .and_then(|wire| {
                    ensure!(
                        regexp.is_none() || rows == 0,
                        "cancelled regexp published {rows} rows"
                    );
                    ensure!(
                        wire.error_type == "USER_ERROR",
                        "unexpected cancellation type: {}",
                        wire.error_type
                    );
                    Ok(())
                })
                .with_context(|| format!("original reader outcome: {error:?}")),
            Ok(ReaderOutcome {
                result: Ok(rows), ..
            }) => Err(anyhow::anyhow!(
                "active cancellation unexpectedly returned rows: {rows:?}"
            )),
            Err(error) => Err(error),
        };
        let primary = combine(activity, combine(combine(cancelled, shutdown), read));
        let (arrival, during, pools) = combine(
            primary,
            query_lifecycle::await_resource_convergence(context, baseline),
        )?;
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, false, deadline)?;
        ensure!(
            terminal.execution_id.as_deref() == Some(arrival.execution.as_str())
                && terminal.worker_node_executions_converged,
            "cancellation did not converge on the observed Execution: {terminal:?}"
        );
        let mut record = serde_json::json!({
            "backend": arrival.backend, "execution_id": arrival.execution,
            "worker_process_id": arrival.worker_process_id,
            "rows_before_error": rows_before_error,
            "during_query": resource_record(&during),
            "pools_during_cancellation": pools,
            "after_cancel": resource_record(&query_lifecycle::resource_snapshot(context)?),
        });
        if let Some((phase, task_key, offset)) = arrival.regexp {
            let detail = detail.context("missing original regexp query infoUri")?;
            let bytes = detail
                .get(StatementDetailView::Full, deadline)
                .map_err(|error| anyhow::anyhow!("read regexp permit details: {error:?}"))?;
            let info: serde_json::Value = serde_json::from_slice(&bytes)?;
            let admission = &info["nova"];
            ensure!(
                admission["grantedAt"].is_string()
                    && admission["releasedAt"].is_string()
                    && admission["releaseReason"] == "USER_CANCELED",
                "missing original permit settlement for {}: {admission}",
                detail.query_id()
            );
            record["query_id"] = detail.query_id().into();
            record["granted_at"] = admission["grantedAt"].clone();
            record["released_at"] = admission["releasedAt"].clone();
            record["release_reason"] = admission["releaseReason"].clone();
            let (stage, task, pending, stop_offset) = await_regexp_exit(
                context,
                arrival.backend,
                &arrival.worker_process_id,
                &arrival.execution,
                &task_key,
                phase,
                offset,
            )?;
            record["task_key"] = task_key.into();
            record["stage"] = stage.into();
            record["task"] = task.into();
            let field = match phase {
                RegexpPhase::Compile => "assembled_nodes",
                RegexpPhase::Search => "search_offset",
                RegexpPhase::Backtrack => "restored_choices",
            };
            record[field] = offset.into();
            record["stop_offset"] = stop_offset.into();
            record["flush_pending"] = pending.into();
        }
        Ok(record)
    })();
    // Revoke every declared Worker, including those on which this attempt had no Task.
    let mut cleanup = Ok(());
    for &(backend, kind) in &selected.faults {
        cleanup = combine(
            cleanup,
            context
                .handle()
                .end_selected_query_lifecycle_fault(backend, kind, &selected.token),
        );
    }
    let drained = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    combine(result, combine(cleanup, drained))
}

fn await_arrival(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    actor: &CancellationQuery,
    regexp: Option<RegexpCase>,
) -> Result<Arrival> {
    loop {
        for backend in 0..context.handle().be_count() {
            if !context.handle().selected_query_lifecycle_fault_hit(
                backend,
                HOLD,
                &selected.token,
            )? {
                continue;
            }
            let Some(binding) = context.handle().selected_execution_observation_binding(
                backend,
                ObservationAction::TaskProtocol.as_str(),
                &selected.token,
                None,
            )?
            else {
                continue;
            };
            let execution = format!(
                "{}:{}:{}",
                binding.query_id_hi, binding.query_id_lo, binding.attempt_id
            );
            let Some(case) = regexp else {
                return Ok(Arrival {
                    backend,
                    worker_process_id: binding.worker_process_id,
                    execution,
                    regexp: None,
                });
            };
            let (before, _, _) = regexp_markers(case.phase);
            let identity = format!("execution_id={execution} ");
            let log = context.handle().be_log_contents(backend)?;
            if let Some(line) = log
                .lines()
                .find(|line| line.contains(before) && line.contains(&identity))
            {
                let task = marker_field(line, "task_key=")?.to_owned();
                let offset = marker_field(line, "offset=")?.parse::<usize>()?;
                ensure!(
                    offset == case.start + MAX_UNOBSERVED_KERNEL_WORK as usize
                        && !actor.is_finished(),
                    "{} did not reach its live boundary from {}: {line}",
                    case.name,
                    case.start
                );
                return Ok(Arrival {
                    backend,
                    worker_process_id: binding.worker_process_id,
                    execution,
                    regexp: Some((case.phase, task, offset)),
                });
            }
        }
        ensure!(
            !actor.is_finished(),
            "query finished before reaching its declared Task hold"
        );
        thread::sleep(
            context
                .remaining("observe exact Task memory hold")?
                .min(Duration::from_millis(25)),
        );
    }
}

fn marker_field<'a>(line: &'a str, key: &str) -> Result<&'a str> {
    line.split_whitespace()
        .find_map(|word| word.strip_prefix(key))
        .with_context(|| format!("original Observation marker omitted {key}"))
}

fn await_regexp_exit(
    context: &mut ScenarioContext,
    backend: usize,
    worker_process_id: &str,
    execution: &str,
    task_key: &str,
    phase: RegexpPhase,
    offset: usize,
) -> Result<(u32, u32, u32, usize)> {
    let execution_field = format!("execution_id={execution} ");
    let task_field = format!("task_key={task_key} ");
    let worker_field = format!("backend={worker_process_id} ");
    loop {
        let log = context.handle().be_log_contents(backend)?;
        let same_task = |line: &&str| line.contains(&execution_field) && line.contains(&task_field);
        let prepared = log
            .lines()
            .filter(same_task)
            .find(|line| line.contains(TASK_PREPARED_DOP) && line.contains(&worker_field));
        if let Some(prepared) = prepared {
            let stage = marker_field(prepared, "stage=")?.parse::<u32>()?;
            let task = marker_field(prepared, "task=")?.parse::<u32>()?;
            let stage_field = format!("stage={stage} ");
            let task_id_field = format!("task={task} ");
            // Worker emits the retained terminal only after the original
            // accepted Task's physical payload is destroyed.
            let terminal = log.lines().find(|line| {
                line.contains(TASK_TERMINAL_RETAINED)
                    && line.contains(&worker_field)
                    && line.contains(&execution_field)
                    && line.contains(&stage_field)
                    && line.contains(&task_id_field)
            });
            if let Some(terminal) = terminal {
                let state = marker_field(terminal, "state=")?;
                ensure!(
                    state == "ABORTED",
                    "regexp Task {task_key} in execution {execution} retired as {state}"
                );
                let events = log
                    .lines()
                    .take_while(|line| *line != terminal)
                    .filter(same_task);
                let (pending, stop_offset) = regexp_refusal(events, phase, offset)?;
                return Ok((stage, task, pending, stop_offset));
            }
        }
        thread::sleep(
            context
                .remaining("observe exact regexp Task stop and termination")?
                .min(Duration::from_millis(25)),
        );
    }
}

fn regexp_refusal<'a>(
    mut events: impl Iterator<Item = &'a str>,
    phase: RegexpPhase,
    offset: usize,
) -> Result<(u32, usize)> {
    let boundary = format!("offset={offset}");
    let mut find = |marker: &str| -> Result<&'a str> {
        events
            .find(|line| {
                line.contains(marker) && line.split_whitespace().any(|field| field == boundary)
            })
            .with_context(|| format!("missing ordered {marker} at {boundary}"))
    };
    let (before, refused, stopped) = regexp_markers(phase);
    find(before)?;
    let refusal = find(refused)?;
    let pending = marker_field(refusal, "pending=")?.parse::<u32>()?;
    ensure!(
        pending <= MAX_UNOBSERVED_KERNEL_WORK,
        "invalid checkpoint work count"
    );
    let stopped = find(stopped)?;
    Ok((pending, marker_field(stopped, "offset=")?.parse()?))
}

fn resource_record(snapshot: &QueryExecutionResourceSnapshot) -> serde_json::Value {
    serde_json::json!({
        "fe_running": snapshot.fe_running,
        "backends": snapshot.backends.iter().map(|backend| serde_json::json!({
            "index": backend.index,
            "process_running": backend.process_running,
            "resources": backend.resources,
        })).collect::<Vec<_>>()
    })
}

struct ReaderOutcome {
    result: std::result::Result<StatementResult, StatementFailure>,
    rows: usize,
}

struct CancellationQuery {
    cancel: CancelHandle,
    actor: Option<JoinHandle<ReaderOutcome>>,
    deadline: Instant,
}
impl CancellationQuery {
    fn start_pending(pending: PendingStatement, deadline: Instant) -> Result<Self> {
        let cancel = pending.cancel_handle();
        let actor = match thread::Builder::new()
            .name("execution-observation-cancel".into())
            .spawn(move || {
                // Keep the count from validated data pages even when the
                // terminal error discards the client's accumulated result.
                let mut rows = 0;
                let result = pending
                    .run_with_page_observer(deadline, |_, received| rows = received, |_| {})
                    .map(|(result, _)| result);
                ReaderOutcome { result, rows }
            }) {
            Ok(actor) => actor,
            Err(primary) => {
                return combine(
                    Err(primary.into()),
                    cancel.delete(deadline).map_err(anyhow::Error::from),
                );
            }
        };
        Ok(Self {
            cancel,
            actor: Some(actor),
            deadline,
        })
    }
    fn is_finished(&self) -> bool {
        self.actor.as_ref().is_none_or(JoinHandle::is_finished)
    }
    fn join(&mut self) -> Result<ReaderOutcome> {
        let actor = self
            .actor
            .take()
            .context("original cancellation reader was already joined")?;
        actor
            .join()
            .map_err(|payload| ActorPanic(Mutex::new(payload)).into())
    }
}
impl Drop for CancellationQuery {
    fn drop(&mut self) {
        if let Some(actor) = self.actor.take() {
            let _ = self.cancel.delete(self.deadline);
            let _ = actor.join();
        }
    }
}
fn combine<T>(primary: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (primary, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(primary), Err(cleanup)) => Err(CleanupFailure { primary, cleanup }.into()),
    }
}
struct CleanupFailure {
    primary: anyhow::Error,
    cleanup: anyhow::Error,
}
impl std::fmt::Display for CleanupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "execution observation failed: {:#}; actual cleanup also failed: {:#}",
            self.primary, self.cleanup
        )
    }
}
impl std::fmt::Debug for CleanupFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for CleanupFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.primary.as_ref())
    }
}
struct ActorPanic(Mutex<Box<dyn std::any::Any + Send>>);
impl std::fmt::Display for ActorPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let _ = &self.0;
        f.write_str("original cancellation reader panicked; its actual payload is retained")
    }
}
impl std::fmt::Debug for ActorPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::error::Error for ActorPanic {}

#[cfg(test)]
mod tests;
