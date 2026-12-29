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

//! Real execution failures, client continuity and actual owner exit.

use crate::actors::sql::{SqlSession, StatementResult, TrinoValue};
use crate::actors::trino_protocol::TrinoClient;
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use crate::scenarios::declarations::DOCKER_ENVIRONMENT;
use crate::scenarios::{
    query_lifecycle::{
        await_resource_convergence, observed_statement, resource_snapshot, single_attempt,
    },
    sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec},
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    QueryLifecycleFailureSite, QueryLifecycleStatementObservation,
    QueryLifecycleStructuredSnapshot, TestClusterOwner,
};
use novarocks_execution_types::failure::{
    FailureClass, FailureEvidence, FailureFact, ResourceDimension, ResourceScope, memory_reason,
};
use novarocks_test_trino_client::{Column, TrinoError, TypeArgument};
use serde_json::{Value, json};
use std::{collections::BTreeSet, fs, path::Path, time::Instant};

mod cluster_memory;
pub(super) use cluster_memory::{EXCHANGE_BUDGET_INPUTS, exchange_memory_layout};
mod cluster_memory_limits;
mod cluster_memory_pressure;
mod heterogeneous;
mod join_budget;
mod window;

const BACKENDS: usize = 3;
// The finite UNION ALL uses real compiled Preparation. The hint is
// statement-scoped; subsequent queries keep their original node limits.
const RESOURCE_SQL: &str = "WITH SESSION query_max_memory_per_node = '0B' SELECT CAST(v AS VARCHAR) AS payload FROM (SELECT 17 AS v UNION ALL SELECT 19) t ORDER BY v";
pub(super) const NEXT_SQL: &str =
    "SELECT CAST(v AS VARCHAR) AS payload FROM (SELECT 17 AS v UNION ALL SELECT 19) t ORDER BY v";
pub(super) const INDEPENDENT_SQL: &str = "SELECT CAST(v AS VARCHAR) AS payload FROM (SELECT TRUE AS v UNION ALL SELECT TRUE) t ORDER BY v";
const JOIN_CONSUMER: &str = "HashBuilderOperator";
const JOIN_RECOVERY_SQL: &str =
    "SELECT CAST(v AS VARCHAR) AS payload FROM (SELECT 29 AS v UNION ALL SELECT 31) t ORDER BY v";

struct JoinCase {
    artifact: &'static str,
    query: &'static str,
    dop: usize,
    high_limit: u64,
    expected: (i64, i64),
    narrow_keys: bool,
    budget: join_budget::Budget,
}

const JOIN_CASES: [JoinCase; 2] = [
    // Six 2048-row loads, one matching key and two 2048-byte ASCII fields per row.
    JoinCase {
        artifact: "rejection-join",
        query: "SELECT count(*), sum(length(a.payload)+length(b.payload)) FROM capacity.geometry.samples a JOIN capacity.geometry.samples b ON a.k = b.k",
        dop: 4,
        high_limit: 48 * 1024 * 1024,
        expected: (12_288, 50_331_648),
        narrow_keys: false,
        budget: join_budget::WIDE,
    },
    // Keep the rows narrow and grow the build index with N distinct keys.
    // Each key matches once, so the sum of both keys is N * (N + 1).
    JoinCase {
        artifact: "rejection-key-build",
        query: "SELECT count(*), sum(a.k + b.k) FROM TABLE(sequence(1, 393216)) a(k) JOIN TABLE(sequence(1, 393216)) b(k) ON a.k = b.k",
        dop: 1,
        high_limit: 192 * 1024 * 1024,
        expected: (393_216, 393_216 * 393_217),
        narrow_keys: true,
        budget: join_budget::KEYS,
    },
];

impl JoinCase {
    fn sql(&self, limit: u64) -> String {
        let placement = if self.narrow_keys {
            String::new()
        } else {
            ", join_distribution_type = 'PARTITIONED', capacity.parquet_max_read_block_row_count = 128".to_owned()
        };
        format!(
            "WITH SESSION novarocks_pipeline_dop = {}, query_max_memory_per_node = '{limit}B'{placement} {}",
            self.dop, self.query
        )
    }
}

pub(super) fn scenarios(options: crate::cli::MemoryOptions) -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(ResourceRecoveryPolicy::default()),
        Box::new(window::WindowRetention::default()),
        Box::new(LastDriverFailure::default()),
        Box::new(heterogeneous::QueryMemoryLimitsPerNode::default()),
        Box::new(cluster_memory::ClusterMemory::new(true)),
        Box::new(cluster_memory::ClusterMemory::new(false)),
        Box::new(cluster_memory::Probe::Drain.scenario()),
        Box::new(
            cluster_memory::Probe::Arbitration {
                reverse: options.reverse,
                physical: options.measurement == Some(crate::cli::Measurement::PoolReclaim),
            }
            .scenario(),
        ),
        Box::new(
            cluster_memory::Probe::Process {
                rise: options.measurement == Some(crate::cli::Measurement::ProcessRise),
            }
            .scenario(),
        ),
    ]
}

// The build side has a single row. Its division depends on a volatile call,
// so the failure occurs inside the executing pipeline. The probe needs the
// build key before it can return a row. Verify the actual group and sibling
// terminals below instead of inferring them from this plan or its DOP.
const LAST_DRIVER_SQL: &str = "WITH SESSION novarocks_pipeline_dop = 1 \
    SELECT CAST(a.k AS VARCHAR) AS payload FROM TABLE(sequence(1, 65536)) a(k) \
    JOIN (SELECT BIGINT '1' / (i - CAST(sleep(1) AS BIGINT)) AS k \
          FROM TABLE(sequence(1, 1)) t(i)) b ON a.k = b.k";

#[derive(Default)]
struct LastDriverFailure {
    intent: SqlIntentOwner,
}

impl Scenario for LastDriverFailure {
    fn name(&self) -> &'static str {
        "execution-failure/last-driver-failure-group-stop"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "task.lifecycle",
            secondary: &["query.recovery"],
        }
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(BACKENDS)
            .with_observation(ScenarioObservation::Prelaunch(
                "original execution failure, driver group stop, sibling abort and Trino terminal",
            ))
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        ensure!(
            cluster_size == BACKENDS,
            "last driver failure requires 1FE+3BE"
        );
        Ok(Some(self.intent.freeze(
            vec![
                observed_statement(LAST_DRIVER_SQL),
                observed_statement(NEXT_SQL),
                observed_statement(INDEPENDENT_SQL),
            ],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        run_rejection_policy(
            context,
            &self.intent,
            FailureClass::Data,
            assert_division_terminal,
        )
    }
}

fn assert_division_terminal(terminal: &QueryLifecycleStructuredSnapshot) -> Result<()> {
    use novarocks_execution_types::failure::domain;
    let fact = terminal
        .failure_fact
        .context("missing original division failure")?;
    // Kernel reason 43 is the stable division-by-zero wire identity.
    ensure!(
        terminal.attempt_id == 1
            && terminal.worker_node_executions_converged
            && fact.class() == FailureClass::Data
            && fact.evidence() == FailureEvidence::Originating
            && fact.reason().domain() == domain::KERNEL.get()
            && fact.reason().code() == 43,
        "lost the originating division error or Worker convergence: {terminal:?}"
    );
    Ok(())
}

fn check_failed_group(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    terminal: &QueryLifecycleStructuredSnapshot,
) -> Result<()> {
    use super::observation_records::{num, records};
    use novarocks_observation_markers::{
        TASK_DRIVER_GROUP_STOPPED, TASK_PREPARED_DOP, TASK_TERMINAL_RETAINED,
    };

    let execution = terminal
        .execution_id
        .as_deref()
        .context("missing failed execution")?;
    let mut rows = Vec::new();
    for index in 0..BACKENDS {
        let Some(binding) = single_attempt::participant(context, selected, index)? else {
            continue;
        };
        single_attempt::check_binding(&binding, terminal)?;
        let stdout = context.handle().be_stdout_contents(index, usize::MAX)?;
        for row in records(
            &stdout,
            &[
                TASK_PREPARED_DOP,
                TASK_DRIVER_GROUP_STOPPED,
                TASK_TERMINAL_RETAINED,
            ],
        ) {
            if row["execution_id"] == execution {
                ensure!(
                    row["backend"] == binding.worker_process_id,
                    "wrong emitting Worker for {row}"
                );
                rows.push(row);
            }
        }
    }
    write_artifact(context, "last-driver-groups.json", &json!(rows))?;
    let Some(QueryLifecycleFailureSite::Task {
        identity,
        phase: novarocks_execution_types::TaskFailurePhase::Execution,
    }) = terminal.failure_site.as_ref()
    else {
        anyhow::bail!("division error lacks its originating execution Task: {terminal:?}");
    };
    let original = identity.query_execution_id();
    ensure!(
        execution
            == format!(
                "{}:{}:{}",
                original.query_id().high(),
                original.query_id().low(),
                original.attempt_id().get()
            ),
        "failure site belongs to a different execution: {identity:?}"
    );
    let process = identity.worker_process_id().to_string();
    let mut group = Vec::new();
    let mut sibling_aborted = false;
    for row in &rows {
        let stage = num(row, "stage")?;
        let task = num(row, "task")?;
        if row["backend"] == process
            && stage == u64::from(identity.stage_id().get())
            && task == u64::from(identity.task_id().get())
        {
            group.push(row);
        } else if row["marker"] == TASK_TERMINAL_RETAINED && row["state"] == "ABORTED" {
            sibling_aborted = true;
        }
    }
    // Only the origin's stdout gives a local order. No cross-process
    // timestamp comparison is needed for the sibling's terminal state.
    let [prepared, stopped, retained] = group.as_slice() else {
        anyhow::bail!(
            "expected one preparation, group stop and terminal on {identity:?}: {group:?}"
        );
    };
    ensure!(
        prepared["marker"] == TASK_PREPARED_DOP
            && num(prepared, "dop")? == 1
            && stopped["marker"] == TASK_DRIVER_GROUP_STOPPED
            && num(stopped, "drivers")? == 1
            && retained["marker"] == TASK_TERMINAL_RETAINED
            && retained["state"] == "FAILED"
            && sibling_aborted,
        "expected a failed single-driver group and an aborted sibling for {identity:?}: {rows:?}"
    );
    context.action(format!("Observed group stop before FAILED on {identity:?} and a distinct ABORTED sibling in {execution}"));
    Ok(())
}

#[derive(Default)]
struct ResourceRecoveryPolicy {
    intent: SqlIntentOwner,
}
impl Scenario for ResourceRecoveryPolicy {
    fn memory_trial_inputs(&self) -> Result<Vec<(&'static str, u64)>> {
        // The high and low executions are sequential. Account for all
        // three local builds at the larger per-node admission limit.
        let local = JOIN_CASES
            .iter()
            .map(|case| case.high_limit)
            .max()
            .context("missing JOIN cases")?;
        Ok(vec![
            ("Worker JOIN per-node limits", BACKENDS as u64 * local),
            ("wide input before partitioning", 6 * 2048 * 2048),
        ])
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.recovery")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!());
        declaration
            .owned_inputs
            .extend(ScenarioDeclaration::container(join_budget::INPUT).owned_inputs);
        declaration
        .with_workers(BACKENDS)
        .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
        .with_environment(DOCKER_ENVIRONMENT)
        .with_observation(ScenarioObservation::Prelaunch("original SQL, typed resource rejection, named join consumers and original Task identities"))
    }
    fn name(&self) -> &'static str {
        "execution-failure/resource-recovery-policy"
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        join_budget::launch(root)
    }
    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let mut statements = vec![
            observed_statement(RESOURCE_SQL),
            observed_statement(NEXT_SQL),
            observed_statement(INDEPENDENT_SQL),
        ];
        for case in &JOIN_CASES {
            statements.push(join_budget::statement(&case.sql(case.high_limit)));
            statements.push(join_budget::statement(&case.sql(case.budget.limit()?)));
        }
        statements.push(observed_statement(JOIN_RECOVERY_SQL));
        Ok(Some(self.intent.freeze_memory(
            statements,
            &Default::default(),
            None,
            cluster_size,
            deadline,
        )?))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        run_rejection_policy(
            context,
            &self.intent,
            FailureClass::Resource,
            assert_resource_terminal,
        )?;
        run_multi_task_rejection(context, &self.intent)
    }
}

fn run_multi_task_rejection(context: &mut ScenarioContext, intent: &SqlIntentOwner) -> Result<()> {
    let baseline = resource_snapshot(context)?;
    let result = run_join_with_recovery(context, intent);
    let cleanup = await_resource_convergence(context, &baseline);
    match (result, cleanup) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(cause), Ok(())) | (Ok(()), Err(cause)) => Err(cause),
        (Err(primary), Err(cleanup)) => Err(primary.context(format!(
            "JOIN resource convergence also failed: {cleanup:#}"
        ))),
    }
}

fn run_join_with_recovery(context: &mut ScenarioContext, intent: &SqlIntentOwner) -> Result<()> {
    let deadline = context.deadline();
    let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    let warehouse = super::connector::create_warehouse(context, "query-work-join")?;
    super::connector::create_catalog(&mut session, "capacity", &warehouse)?;
    session.execute("CREATE SCHEMA capacity.geometry")?;
    session.execute(format!(
        "CREATE TABLE capacity.geometry.samples (k BIGINT, payload VARCHAR)
        WITH (partitioning = ARRAY['truncate(k, {})'])",
        join_budget::FILE_ROWS
    ))?;
    for group in 0..6 {
        let first = group * 2048 + 1;
        let last = (group + 1) * 2048;
        let write = session.execute(format!(
            "INSERT INTO capacity.geometry.samples SELECT i, rpad(CAST(i AS varchar), 2048, 'x') FROM TABLE(sequence({first}, {last})) t(i)"
        ))?;
        crate::actors::sql::expect_update_count(&write, 2048)?;
    }

    join_budget::check_files(context, &mut session)?;
    crate::scenarios::warm_memory(context, "capacity.geometry.samples", "k", 6 * 2048)?;
    for (i, case) in JOIN_CASES.iter().enumerate() {
        run_join_pair(context, intent, &mut session, case, 3 + 2 * i)?;
    }
    Ok(())
}

fn run_join_pair(
    context: &mut ScenarioContext,
    intent: &SqlIntentOwner,
    session: &mut SqlSession,
    case: &JoinCase,
    first: usize,
) -> Result<()> {
    let deadline = context.deadline();
    let prefix = case.artifact;
    // The same physical query and DOP run with two statement limits. EXPLAIN
    // is separate so the actual rejection never depends on profile collection.
    let low = case.budget.limit()?;
    let high_sql = case.sql(case.high_limit);
    let plan = session.execute(format!("EXPLAIN {high_sql}"))?;
    let lines = plan
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Text(line)] => Ok(line.as_str()),
            _ => anyhow::bail!("JOIN EXPLAIN returned an invalid plan row: {row:?}"),
        })
        .collect::<Result<Vec<_>>>()?;
    write_artifact(
        context,
        &format!("{prefix}-plan.json"),
        &json!({
            "query_id":plan.query_id, "sql":high_sql, "plan":lines, "target":JOIN_CONSUMER,
            "prefix_envelope":case.budget.prefix, "required_build":case.budget.build, "low_limit":low,
        }),
    )?;
    ensure!(
        lines.iter().any(|line| line.contains(if case.narrow_keys {
            "HASH JOIN ("
        } else {
            "HASH JOIN (PARTITIONED,"
        })),
        "expected a physical hash join: {lines:?}"
    );

    for (index, limit) in [(first, case.high_limit), (first + 1, low)] {
        let selected = intent.take(index)?;
        let pending = session.submit(&selected.sql)?;
        let query_id = pending.query_id.clone();
        let cancel = pending.cancel_handle();
        let (pending, binding) = selected.arm_pending(context, pending, &selected.sql)?;
        let result = crate::runner::memory_trials::observe_execution(
            context.memory_peer.clone(),
            &format!("{prefix}-{index}"),
            pending.submission_observation().detail.cloned(),
            deadline,
            || {
                let healthy = limit == case.high_limit;
                let wire_error = if healthy {
                    let observed = run_original_pending(session, pending, deadline)?;
                    check_join_columns(&observed.columns)?;
                    let [row] = observed.rows.as_slice() else {
                        anyhow::bail!(
                            "distributed JOIN returned {} aggregate rows",
                            observed.rows.len()
                        );
                    };
                    let [TrinoValue::Integer(count), TrinoValue::Integer(total)] = row.as_slice()
                    else {
                        anyhow::bail!("distributed JOIN returned invalid aggregate types: {row:?}");
                    };
                    write_artifact(
                        context,
                        &format!("{prefix}-result.json"),
                        &json!({"query_id":observed.query_id,"rows":[[count,total]]}),
                    )?;
                    ensure!(
                        (*count, *total) == case.expected,
                        "distributed JOIN changed its aggregate result: {row:?}"
                    );
                    None
                } else {
                    let actor = TrinoClient::new(
                        context.trino_port(),
                        context.sql_user(),
                        deadline,
                        &context.scenario_root().join(format!("{prefix}-pages")),
                    )?;
                    let uri = pending
                        .initial_next_uri
                        .clone()
                        .context("distributed JOIN omitted its continuation")?;
                    let observed = observe_zero_row_failure_with_columns(
                        &actor,
                        &pending.query_id,
                        uri,
                        check_join_columns,
                    )?;
                    let error: TrinoError = serde_json::from_value(observed["error"].clone())?;
                    write_artifact(context, &format!("{prefix}-error.json"), &observed)?;
                    Some(error)
                };
                let terminal = context
                    .handle()
                    .await_query_lifecycle_statement_observation(&binding, healthy, deadline)?;
                if let Some(error) = &wire_error {
                    write_artifact(
                        context,
                        &format!("{prefix}-original-terminal.json"),
                        &terminal_json(&terminal),
                    )?;
                    assert_query_memory_per_node_error(error)?;
                    assert_query_memory_per_node_terminal(&terminal, limit)?;
                } else {
                    assert_healthy_terminal(&terminal)?;
                }
                let (inventory, builder_bytes) =
                    prepared_join_tasks(context, &selected, &terminal, case, limit)?;
                write_artifact(
                    context,
                    &format!("{prefix}-{limit}.json"),
                    &json!({"query_id":query_id,"sql":selected.sql,"limit":limit,"terminal":terminal_json(&terminal),"backends":inventory}),
                )?;
                if let Some(error) = wire_error {
                    join_budget::check_client(&terminal, &error)?;
                    context.action(format!(
                    "observed {JOIN_CONSUMER} holding {builder_bytes} bytes during original JOIN build custody"
                ));
                    if !case.narrow_keys {
                        return Ok(());
                    }
                    check_join_recovery(
                        context,
                        intent.take(3 + 2 * JOIN_CASES.len())?,
                        &query_id,
                        &terminal,
                    )?;
                }
                Ok(())
            },
        );
        let result = result.map_err(|primary| match cancel.delete(deadline) {
            Ok(()) => primary,
            Err(cleanup) => primary.context(format!(
                "cancel exact JOIN after observation error: {cleanup}"
            )),
        });
        let settled = context
            .handle()
            .drain_query_lifecycle_statement_binding(&binding, deadline);
        match (result, settled) {
            (Ok(()), Ok(())) => {}
            (Err(error), Ok(())) | (Ok(()), Err(error)) => return Err(error),
            (Err(error), Err(cleanup)) => {
                return Err(error.context(format!("drain exact JOIN after rejection: {cleanup}")));
            }
        }
    }
    Ok(())
}

fn check_join_recovery(
    context: &mut ScenarioContext,
    selected: SelectedStatement,
    failed_id: &str,
    failed: &QueryLifecycleStructuredSnapshot,
) -> Result<()> {
    let deadline = context.deadline();
    let mut independent = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    let pending = independent.submit(&selected.sql)?;
    let (pending, binding) = selected.arm_pending(context, pending, &selected.sql)?;
    let result: Result<()> = (|| {
        let output = run_original_pending(&mut independent, pending, deadline)?;
        assert_text_rows(&output, &["29", "31"])?;
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(&binding, true, deadline)?;
        assert_healthy_terminal(&terminal)?;
        single_attempt::check_resubmission(
            context,
            failed_id,
            failed,
            &output.query_id,
            &terminal,
        )?;
        write_artifact(
            context,
            "rejection-join-independent.json",
            &json!({"query_id":output.query_id,"terminal":terminal_json(&terminal)}),
        )
    })();
    let drain = context
        .handle()
        .drain_query_lifecycle_statement_binding(&binding, deadline);
    match (result, drain) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(cause), Ok(())) | (Ok(()), Err(cause)) => Err(cause),
        (Err(primary), Err(cleanup)) => Err(primary.context(format!(
            "drain independent JOIN recovery statement: {cleanup:#}"
        ))),
    }
}

fn prepared_join_tasks(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    terminal: &QueryLifecycleStructuredSnapshot,
    case: &JoinCase,
    limit: u64,
) -> Result<(Vec<Value>, u64)> {
    use novarocks_observation_markers::{ObservationAction, TASK_PREPARED_DOP};
    let failed = join_budget::failure_task(terminal)?;
    let mut saw_build = false;
    let mut retained_rows = Vec::new();
    let mut builder_bytes = 0;
    let execution = terminal
        .execution_id
        .as_deref()
        .context("distributed JOIN omitted its execution identity")?;
    let rejecting_process = match terminal.failure_site.as_ref() {
        Some(
            QueryLifecycleFailureSite::Task { identity, .. }
            | QueryLifecycleFailureSite::TaskControl { identity }
            | QueryLifecycleFailureSite::RootRead { root: identity },
        ) => Some(identity.worker_process_id()),
        Some(QueryLifecycleFailureSite::Operation { node_execution, .. }) => {
            Some(node_execution.worker_process_id())
        }
        Some(QueryLifecycleFailureSite::Backend { process }) => Some(*process),
        _ => None,
    };
    ensure!(
        terminal.failure_fact.is_none() || rejecting_process.is_some(),
        "rejected JOIN omitted its originating BE process"
    );
    let mut inventory = Vec::with_capacity(BACKENDS);
    let mut multiple_tasks = false;
    for index in 0..BACKENDS {
        let owner = context.handle();
        let binding = owner.selected_execution_observation_binding(
            index,
            ObservationAction::TaskProtocol.as_str(),
            &selected.token,
            None,
        )?;
        let process = binding
            .as_ref()
            .map(|binding| binding.process())
            .transpose()?;
        let stdout = owner.be_stdout_contents(index, usize::MAX)?;
        let mut tasks = BTreeSet::new();
        let mut prepared_dops = BTreeSet::new();
        for line in stdout.lines() {
            let Some((_, marker)) = line.split_once(TASK_PREPARED_DOP) else {
                continue;
            };
            let field = |key: &str| {
                marker
                    .split_ascii_whitespace()
                    .filter_map(|value| value.split_once('='))
                    .find_map(|(name, value)| (name == key).then_some(value))
            };
            if field("execution_id") != Some(execution) {
                continue;
            }
            let backend = field("backend")
                .context("prepared Task omitted its process identity")?
                .parse::<novarocks_cluster_types::WorkerProcessId>()?;
            let original = binding
                .as_ref()
                .context("prepared Task lacked its original binding")?;
            let bound = original.execution()?;
            ensure!(
                Some(backend) == process
                    && execution
                        == format!(
                            "{}:{}:{}",
                            bound.query_id().high(),
                            bound.query_id().low(),
                            bound.attempt_id().get()
                        ),
                "prepared Task belongs to another process or execution"
            );
            let task = (
                field("stage")
                    .context("prepared Task omitted its stage")?
                    .parse::<u32>()?,
                field("task")
                    .context("prepared Task omitted its ordinal")?
                    .parse::<u32>()?,
            );
            let dop = field("dop")
                .context("prepared Task omitted its DOP")?
                .parse::<std::num::NonZeroUsize>()?;
            tasks.insert(task);
            prepared_dops.insert((task, dop));
        }
        multiple_tasks |=
            tasks.len() >= 2 && rejecting_process.is_none_or(|failed| Some(failed) == process);
        let work = if let Some(worker) = process.filter(|_| !tasks.is_empty()) {
            let is_origin = Some(worker) == rejecting_process;
            let original = join_budget::Original {
                case,
                limit,
                terminal,
                failed: failed.as_deref().filter(|_| is_origin),
            };
            let planned = prepared_dops
                .iter()
                .filter_map(|(task, dop)| (dop.get() == case.dop).then_some(*task))
                .collect();
            let evidence = original.verify(context, index, &worker.to_string(), &planned)?;
            if evidence.captured {
                saw_build = true;
                retained_rows.push(evidence.closed_rows);
                if is_origin {
                    builder_bytes = evidence.retained_bytes;
                }
            }
            Some(evidence.role)
        } else {
            None
        };
        inventory.push(json!({
            "memory":work,
            "backend_index":index,
            "worker_process":process.map(|id| id.to_string()),
            "tasks":tasks,"prepared_dops":prepared_dops,
        }));
    }
    ensure!(
        multiple_tasks,
        "distributed JOIN did not show multiple prepared Tasks on the original BE"
    );
    ensure!(
        saw_build && (failed.is_none() || builder_bytes > 0),
        "JOIN lacked original build custody before the terminal"
    );
    if failed.is_none() && !case.narrow_keys {
        join_budget::check_partitions(&retained_rows)?;
    }
    Ok((inventory, builder_bytes))
}

/// A finite real-SQL fixture shared by the two explicit rejection scenarios.
/// The supplied oracle reads the original canonical terminal; no cause is
/// injected, guessed from text, or reconstructed by this helper.
pub(super) fn run_rejection_policy(
    context: &mut ScenarioContext,
    intent: &SqlIntentOwner,
    expected_class: FailureClass,
    terminal_oracle: fn(&QueryLifecycleStructuredSnapshot) -> Result<()>,
) -> Result<()> {
    ensure!(
        context.handle().be_count() == BACKENDS,
        "execution rejection requires 1FE+3BE"
    );
    let baseline = resource_snapshot(context)?;
    ensure!(
        baseline.fe_running && baseline.backends.iter().all(|b| b.process_running),
        "execution rejection baseline contains a stopped role"
    );
    let processes = context.recheck_live_process_launch_identities()?;
    let resource = intent.take(0)?;
    let next = intent.take(1)?;
    let independent = intent.take(2)?;
    let mut observations = Vec::new();
    let result = run_rejection_body(
        context,
        &resource,
        &next,
        &independent,
        &mut observations,
        expected_class,
        terminal_oracle,
    );
    // All client futures have settled and their streams have been dropped
    // before draining these exact statement bindings and real owners.
    let mut cleanup_failures = Vec::new();
    for observation in &observations {
        let deadline = context.deadline();
        if let Err(error) = context
            .handle()
            .drain_query_lifecycle_statement_binding(observation, deadline)
        {
            cleanup_failures
                .push(error.context("drain exact rejection-scenario statement binding"));
        }
    }
    if let Err(error) = await_resource_convergence(context, &baseline) {
        cleanup_failures.push(error);
    }
    match context.recheck_live_process_launch_identities() {
        Ok(after) if after == processes => {}
        Ok(_) => cleanup_failures.push(anyhow::anyhow!(
            "execution rejection changed a live role process identity"
        )),
        Err(error) => cleanup_failures.push(error),
    }
    match resource_snapshot(context) {
        Ok(after) => {
            if let Err(error) = write_artifact(
                context,
                "rejection-cleanup.json",
                &json!({
                    "processes_before": processes,
                    "resources_before": resource_json(&baseline),
                    "resources_after": resource_json(&after),
                    "cleanup_complete": cleanup_failures.is_empty(),
                }),
            ) {
                cleanup_failures.push(error);
            }
        }
        Err(error) => cleanup_failures.push(error),
    }
    match (result, cleanup_failures.is_empty()) {
        (Ok(()), true) => Ok(()),
        (Err(primary), true) => Err(primary),
        (Ok(()), false) => Err(anyhow::anyhow!(
            "rejection-scenario cleanup failed: {cleanup_failures:#?}"
        )),
        (Err(primary), false) => Err(primary.context(format!(
            "rejection-scenario cleanup also failed: {cleanup_failures:#?}"
        ))),
    }
}

fn run_rejection_body(
    context: &mut ScenarioContext,
    resource: &SelectedStatement,
    next: &SelectedStatement,
    independent: &SelectedStatement,
    observations: &mut Vec<QueryLifecycleStatementObservation>,
    expected_class: FailureClass,
    terminal_oracle: fn(&QueryLifecycleStructuredSnapshot) -> Result<()>,
) -> Result<()> {
    let deadline = context.deadline();
    let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    let pending = session.submit(&resource.sql)?;
    let cancel = pending.cancel_handle();
    let (pending, observation) = resource.arm_pending(context, pending, &resource.sql)?;
    observations.push(observation.clone());
    let query_id = pending.query_id.clone();
    let detail = pending.submission_observation().detail.cloned();
    let first_uri = pending
        .initial_next_uri
        .clone()
        .context("rejection POST omitted its unstarted continuation")?;
    let actor = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        deadline,
        &context.scenario_root().join("rejection-pages"),
    )?;
    let observed = observe_zero_row_failure(&actor, &query_id, first_uri);
    let observed = match observed {
        Ok(value) => value,
        Err(primary) => {
            return match cancel.delete(deadline) {
                Ok(()) => Err(primary),
                Err(cleanup) => {
                    Err(primary.context(format!("cancel exact rejection continuation: {cleanup}")))
                }
            };
        }
    };
    drop(pending);
    write_artifact(context, "rejection-original-error.json", &observed)?;
    let error: TrinoError = serde_json::from_value(observed["error"].clone())?;
    let terminal = context
        .handle()
        .await_query_lifecycle_statement_observation(&observation, false, deadline)?;
    write_artifact(
        context,
        "rejection-terminal.json",
        &terminal_json(&terminal),
    )?;
    match expected_class {
        FailureClass::Data => {
            check_failed_group(context, resource, &terminal)?;
            ensure!(
                error.error_code == 8
                    && error.error_name == "DIVISION_BY_ZERO"
                    && error.error_type == "USER_ERROR"
                    && error
                        .message
                        .starts_with("[query.execution.division_by_zero] "),
                "original driver failure changed on the Trino terminal page: {error:?}"
            );
        }
        FailureClass::Resource => assert_query_memory_per_node_error(&error)?,
        FailureClass::Representation => ensure!(
            error.error_code == 131072
                && error.error_name == "GENERIC_INSUFFICIENT_RESOURCES"
                && error.error_type == "INSUFFICIENT_RESOURCES"
                && error
                    .message
                    .starts_with("[query.execution.representation] "),
            "original representation rejection changed typed Trino identity: {error:?}"
        ),
        _ => anyhow::bail!("unsupported original rejection class"),
    }
    terminal_oracle(&terminal)?;
    ensure!(
        terminal
            .failure_fact
            .is_some_and(|fact| fact.class() == expected_class),
        "public rejection class differs from the authoritative original failure"
    );
    single_attempt::check_pending_details(
        context,
        &detail.context("rejected POST omitted infoUri")?,
        &terminal,
    )?;
    let mut executions = Vec::new();
    for index in 0..BACKENDS {
        if let Some(binding) = context.handle().selected_execution_observation_binding(
            index,
            novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
            &resource.token,
            None,
        )? {
            single_attempt::check_binding(&binding, &terminal)?;
            executions.push(json!({"backend_index":index,"worker_process_id":binding.worker_process_id,
                "query_id_hi":binding.query_id_hi,"query_id_lo":binding.query_id_lo,"attempt_id":binding.attempt_id}));
        }
    }
    write_artifact(context, "rejection-attempts.json", &json!(executions))?;
    ensure!(
        !executions.is_empty(),
        "original rejection lacks any worker execution binding"
    );
    context.action("observed zero public rows, exact typed rejection, authoritative original failure, attempt 1 and actual Worker convergence");
    context
        .handle()
        .drain_query_lifecycle_statement_binding(&observations[0], deadline)?;
    observations.remove(0);
    // The same explicit session is reused; socket identity is not a Trino contract.
    let pending = session.submit(&next.sql)?;
    let next_detail = pending.submission_observation().detail.cloned();
    let (pending, next_observation) = next.arm_pending(context, pending, &next.sql)?;
    observations.push(next_observation.clone());
    let next_result = run_original_pending(&mut session, pending, deadline)?;
    assert_text_rows(&next_result, &["17", "19"])?;
    write_artifact(
        context,
        "rejection-next-session-statement.json",
        &json!({"query_id":next_result.query_id,"columns":next_result.columns,
        "rows":next_result.rows.iter().map(|row| match row.as_slice() {
            [TrinoValue::Text(value)] => Some(value.as_str()), _ => None,
        }).collect::<Vec<_>>()}),
    )?;
    let next_terminal = context
        .handle()
        .await_query_lifecycle_statement_observation(&next_observation, true, deadline)?;
    assert_healthy_terminal(&next_terminal)?;
    single_attempt::check_resubmission(
        context,
        &query_id,
        &terminal,
        &next_result.query_id,
        &next_terminal,
    )?;
    single_attempt::check_pending_details(
        context,
        &next_detail.context("continuity POST omitted infoUri")?,
        &next_terminal,
    )?;
    write_artifact(
        context,
        "rejection-next-terminal.json",
        &terminal_json(&next_terminal),
    )?;
    let mut other = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    let pending = other.submit(&independent.sql)?;
    let other_detail = pending.submission_observation().detail.cloned();
    let (pending, other_observation) =
        independent.arm_pending(context, pending, &independent.sql)?;
    observations.push(other_observation.clone());
    let other_result = run_original_pending(&mut other, pending, deadline)?;
    assert_text_rows(&other_result, &["true", "true"])?;
    let other_terminal = context
        .handle()
        .await_query_lifecycle_statement_observation(&other_observation, true, deadline)?;
    assert_healthy_terminal(&other_terminal)?;
    single_attempt::check_resubmission(
        context,
        &query_id,
        &terminal,
        &other_result.query_id,
        &other_terminal,
    )?;
    single_attempt::check_pending_details(
        context,
        &other_detail.context("independent POST omitted infoUri")?,
        &other_terminal,
    )?;
    ensure!(
        other_terminal.execution_id != next_terminal.execution_id
            && other_result.query_id != next_result.query_id,
        "continuity statements reused the failed or peer logical execution"
    );
    write_artifact(
        context,
        "rejection-independent-terminal.json",
        &terminal_json(&other_terminal),
    )?;
    context.action("verified explicit-session next statement and independent Query returned exact typed rows after rejection");
    Ok(())
}

pub(super) fn run_original_pending(
    session: &mut SqlSession,
    pending: crate::actors::sql::PendingStatement,
    deadline: Instant,
) -> Result<StatementResult> {
    let cancel = pending.cancel_handle();
    match session.run_pending(pending) {
        Ok(result) => Ok(result),
        Err(primary @ crate::actors::sql::StatementFailure::Trino(_)) => Err(primary.into()),
        Err(primary) => match cancel.delete(deadline) {
            Ok(()) => Err(primary.into()),
            Err(cleanup) => Err(anyhow::Error::new(primary)
                .context(format!("cancel original continuity statement: {cleanup}"))),
        },
    }
}

pub(super) fn check_payload_columns(columns: &[Column]) -> Result<()> {
    ensure!(
        columns.len() == 1
            && columns[0].name == "payload"
            && columns[0].type_name == "varchar"
            && columns[0].type_signature.raw_type == "varchar"
            && columns[0].type_signature.arguments == [TypeArgument::Long(2_147_483_647)],
        "original payload declaration differs from nullable VARCHAR: {columns:?}"
    );
    Ok(())
}

fn check_join_columns(columns: &[Column]) -> Result<()> {
    ensure!(
        columns.len() == 2
            && columns
                .iter()
                .zip(["_col0", "_col1"])
                .all(|(column, name)| {
                    column.name == name
                        && column.type_name == "bigint"
                        && column.type_signature.raw_type == "bigint"
                        && column.type_signature.arguments.is_empty()
                }),
        "original join result must declare two BIGINT columns: {columns:?}"
    );
    Ok(())
}

/// A finite failure page owns its actual response reader through EOF/Join.
/// It also carries the visible-prefix scenario's one complete small row.
pub(super) fn read_negative_page(
    actor: &TrinoClient,
    uri: &str,
) -> Result<crate::actors::trino_protocol::RawResponse> {
    let mut held = actor.open_get(uri)?;
    let status = held.status();
    let headers = held.headers().clone();
    let read = (|| -> Result<Vec<u8>> {
        let mut body = Vec::new();
        loop {
            let step = held.read_step(4096)?;
            body.extend_from_slice(&step.bytes);
            // These scenarios require zero rows or one small visible-prefix row;
            // this finite diagnostic bound exceeds their full metadata/error.
            ensure!(
                body.len() <= 128 * 1024,
                "finite failure page exceeded its bounded envelope"
            );
            if step.eof {
                return Ok(body);
            }
        }
    })();
    let joined = if read.is_ok() {
        held.settle()
    } else {
        held.interrupt()
    };
    let settled = joined.require_clean();
    match (read, settled) {
        (Ok(body), Ok(())) => Ok(crate::actors::trino_protocol::RawResponse {
            status,
            headers,
            body,
        }),
        (Err(primary), Ok(())) | (Ok(_), Err(primary)) => Err(primary),
        (Err(primary), Err(cleanup)) => {
            Err(primary.context(format!("original HTTP reader Join failed: {cleanup:#}")))
        }
    }
}

pub(super) fn observe_zero_row_failure(
    actor: &TrinoClient,
    query: &str,
    uri: String,
) -> Result<Value> {
    observe_zero_row_failure_with_columns(actor, query, uri, check_payload_columns)
}

fn observe_zero_row_failure_with_columns(
    actor: &TrinoClient,
    query: &str,
    mut uri: String,
    check_columns: impl Fn(&[Column]) -> Result<()>,
) -> Result<Value> {
    let mut columns = None;
    let mut pages = 0u64;
    loop {
        let raw = read_negative_page(actor, &uri)?;
        ensure!(
            raw.status == 200,
            "execution rejection was not a typed HTTP200 SQL error"
        );
        let page = raw.json()?;
        ensure!(
            page["id"].as_str() == Some(query)
                && page.get("updateType").is_none_or(Value::is_null)
                && page.get("updateCount").is_none_or(Value::is_null),
            "rejection page changed query identity or became a completion"
        );
        ensure!(
            page.get("data")
                .is_none_or(|data| data.is_null() || data.as_array().is_some_and(Vec::is_empty)),
            "rejected query published a visible row"
        );
        if let Some(value) = page.get("columns").filter(|v| !v.is_null()) {
            let actual: Vec<Column> = serde_json::from_value(value.clone())?;
            check_columns(&actual)?;
            ensure!(
                columns.as_ref().is_none_or(|old| old == &actual),
                "rejection columns changed"
            );
            columns = Some(actual);
        }
        pages = pages
            .checked_add(1)
            .context("rejection page count overflow")?;
        if let Some(error) = page.get("error").filter(|v| !v.is_null()) {
            let error: TrinoError = serde_json::from_value(error.clone())?;
            ensure!(
                raw.next_uri()?.is_none() && page["stats"]["state"] == "FAILED",
                "execution rejection was not the original terminal error page"
            );
            return Ok(
                json!({"query_id":query,"pages":pages,"rows":0,"columns":columns,"error":error}),
            );
        }
        uri = raw
            .next_uri()?
            .context("execution rejection unexpectedly completed successfully")?;
    }
}

pub(super) fn check_limit_message(
    terminal: &QueryLifecycleStructuredSnapshot,
    error: &TrinoError,
) -> Result<()> {
    join_budget::check_client(terminal, error)
}

fn assert_resource_terminal(terminal: &QueryLifecycleStructuredSnapshot) -> Result<()> {
    assert_query_memory_per_node_terminal(terminal, 0)
}

pub(super) fn assert_query_memory_per_node_terminal(
    terminal: &QueryLifecycleStructuredSnapshot,
    limit: u64,
) -> Result<()> {
    ensure!(
        terminal.execution_id.is_some() && terminal.attempt_id == 1,
        "hard-limit rejection did not retain the original attempt"
    );
    let fact = terminal
        .failure_fact
        .context("selected terminal omitted the authoritative canonical failure fact")?;
    assert_query_memory_per_node_fact(fact, terminal.failure_detail.as_deref(), limit)?;
    ensure!(
        terminal.worker_node_executions_converged,
        "selected attempt did not obtain actual Worker context convergence"
    );
    Ok(())
}

pub(super) fn assert_query_memory_per_node_error(error: &TrinoError) -> Result<()> {
    ensure!(
        error.error_code == 131079
            && error.error_name == "EXCEEDED_LOCAL_MEMORY_LIMIT"
            && error.error_type == "INSUFFICIENT_RESOURCES"
            && error
                .message
                .starts_with("Query exceeded per-node memory limit of ")
            && error.message.contains(" [Allocated: ")
            && error.message.contains(", Delta: "),
        "original per-node query memory limit changed typed Trino identity: {error:?}"
    );
    Ok(())
}

pub(super) fn assert_query_memory_per_node_fact(
    fact: FailureFact,
    detail: Option<&str>,
    limit: u64,
) -> Result<()> {
    use novarocks_execution_types::local_memory::{LocalMemoryConsumers, LocalMemoryLimitFacts};
    let detail = detail.context("per-node query memory refusal omitted original detail")?;
    LocalMemoryConsumers::decode(detail).context("invalid per-node query memory consumers")?;
    let facts = LocalMemoryLimitFacts::from_failure(fact, detail)
        .context("invalid per-node query memory facts")?;
    ensure!(
        fact.class() == FailureClass::Resource
            && fact.evidence() == FailureEvidence::Originating
            && fact.reason() == memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT,
        "selected failure was not the original per-node query memory hard limit: {fact:?}"
    );
    let resource = fact
        .resource()
        .context("per-node query memory limit omitted resource facts")?;
    ensure!(
        fact.row_position().is_none()
            && fact.representation().is_none()
            && matches!(resource.request_scope, None | Some(ResourceScope::Request))
            && resource.constraint_scope == Some(ResourceScope::Query)
            && resource.dimension == ResourceDimension::Bytes
            && resource.limit == Some(limit)
            && resource.live.is_none()
            && resource.requested.is_some_and(|bytes| bytes > 0)
            && facts.limit_bytes == limit
            && facts.delta_bytes == resource.required_growth.or(resource.requested).unwrap()
            && (i128::from(facts.allocated_bytes) + i128::from(facts.delta_bytes)
                > i128::from(limit)
                || resource.request_scope == Some(ResourceScope::Request)
                    && resource.requested.is_some_and(|value| value > limit)),
        "per-node query memory refusal lost the original commitment and requested growth: {resource:?}"
    );
    Ok(())
}

pub(super) fn assert_healthy_terminal(terminal: &QueryLifecycleStructuredSnapshot) -> Result<()> {
    ensure!(
        terminal.execution_id.is_some()
            && terminal.attempt_id == 1
            && terminal.failure_fact.is_none()
            && terminal.worker_node_executions_converged,
        "healthy continuity query did not finish and actually converge: {terminal:?}"
    );
    Ok(())
}

pub(super) fn assert_text_rows(observed: &StatementResult, expected: &[&str]) -> Result<()> {
    check_payload_columns(&observed.columns)?;
    ensure!(
        observed.is_result_set() && observed.rows.len() == expected.len(),
        "healthy query returned another complete result shape"
    );
    for (row, expected) in observed.rows.iter().zip(expected) {
        ensure!(
            matches!(row.as_slice(),[TrinoValue::Text(value)] if value==expected),
            "healthy query changed exact text value/NULL/type"
        );
    }
    Ok(())
}

pub(super) fn terminal_json(terminal: &QueryLifecycleStructuredSnapshot) -> Value {
    json!({
        "execution_id": terminal.execution_id,
        "process_namespace": terminal.process_namespace,
        "local_sequence": terminal.local_sequence,
        "attempt_id": terminal.attempt_id,
        "worker_node_executions_converged": terminal.worker_node_executions_converged,
        "failure_fact": terminal.failure_fact.map(fact_json),
        "failure_detail": terminal.failure_detail,
        "failure_site": terminal.failure_site.as_ref().map(|site| format!("{site:?}")),
    })
}
fn fact_json(fact: FailureFact) -> Value {
    json!({
        "class": format!("{:?}", fact.class()),
        "evidence": format!("{:?}", fact.evidence()),
        "reason": {"domain": fact.reason().domain(), "code": fact.reason().code()},
        "row_position": fact.row_position().map(|row| json!({
            "selected_ordinal": row.selected_ordinal, "batch_row": row.batch_row,
        })),
        "representation": fact.representation().map(|r| json!({
            "boundary": format!("{:?}", r.boundary),
            "layout": {"domain": r.layout.domain.get(), "code": r.layout.code.get()},
            "required": r.required, "extent_limit": r.extent_limit,
            "representable_prefix": r.representable_prefix,
        })),
        "resource": fact.resource().map(|r| json!({
            "request_scope": r.request_scope.map(|v| format!("{v:?}")),
            "constraint_scope": r.constraint_scope.map(|v| format!("{v:?}")),
            "dimension": format!("{:?}", r.dimension),
            "requested": r.requested, "required_growth": r.required_growth,
            "limit": r.limit, "live": r.live, "committed": r.committed,
        })),
    })
}
fn resource_json(snapshot: &novarocks_cluster_harness::QueryExecutionResourceSnapshot) -> Value {
    json!({"fe_running": snapshot.fe_running, "backends": snapshot.backends.iter().map(|b| json!({
        "index": b.index, "process_running": b.process_running, "resources": b.resources,
    })).collect::<Vec<_>>()})
}
pub(super) fn write_artifact(context: &ScenarioContext, name: &str, value: &Value) -> Result<()> {
    fs::write(
        context.scenario_root().join(name),
        serde_json::to_vec_pretty(value)?,
    )
    .with_context(|| format!("write original resource-scenario evidence {name}"))
}

#[cfg(test)]
mod tests;
