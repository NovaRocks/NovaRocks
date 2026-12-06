// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! A frozen plan identifies an edge. Only a nonempty handoff by its actual
//! receiver, with both original Task identities, supplies distribution evidence.

use super::{
    CATALOG, DATABASE, Scenario, ScenarioContext, SqlIntentOwner, SqlSession, StatementResult,
    StatementSpec, TrinoValue, require_result_types,
};
use crate::scenario::ScenarioFeatures;
use crate::scenarios::{
    connector::{connector_launch_config, create_catalog, create_warehouse},
    exchange_flow::{self, ExplainedReceiver, explain_with_settings, file_geometry, retain},
    query_lifecycle::{await_resource_convergence, resource_snapshot},
    sql_execution_controls::SelectedStatement,
    writer_statement_actor::combine,
};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::{
    QueryExecutionResourceSnapshot, QueryLifecycleStructuredSnapshot, TestClusterOwner,
};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use novarocks_failpoint::observation_marker::{
    EXCHANGE_SNAPSHOT, EXCHANGE_SOURCE_HANDOFF, ObservationAction, QUERY_WORK_RETIREMENT,
    ROOT_ASYNC_WORK_COMPLETED, TASK_CREATE_APPLIED, WRITER_DIAGNOSTIC,
};
use novarocks_functions::{
    KernelFailure,
    json_value::{JsonWork, parse},
};
use novarocks_types::identity::QueryId;
use serde::Serialize;
use serde_json::json;
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    time::Instant,
};

const WITNESS_BACKENDS: usize = 3;
const MATCH_PROBES: i64 = 48;
const MATCH_BUILDS: i64 = 12;
const GROUP_ROWS_PER_FILE: i64 = 4096;
const HASH_V1: &str = "algorithm=novarocks.exchange.v1";

#[derive(Default)]
pub(super) struct JsonRelationalKeys {
    intent: SqlIntentOwner,
}

#[derive(Clone, Copy)]
enum Phase {
    PartitionedJoin,
    BroadcastJoin,
    Group,
    Mark,
}

impl Phase {
    const ALL: [Self; 4] = [
        Self::PartitionedJoin,
        Self::BroadcastJoin,
        Self::Group,
        Self::Mark,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::PartitionedJoin => "partitioned-join",
            Self::BroadcastJoin => "broadcast-join",
            Self::Group => "group",
            Self::Mark => "complete-broadcast-mark",
        }
    }

    fn sql(self) -> String {
        match self {
            Self::PartitionedJoin | Self::BroadcastJoin => format!(
                "SELECT p.id, b.id, json_format(p.j), json_format(b.j) \
                 FROM (SELECT id, json_parse(txt) j FROM {CATALOG}.{DATABASE}.probe{}) p \
                 LEFT JOIN (SELECT id, json_parse(txt) j FROM {CATALOG}.{DATABASE}.build) b \
                 ON p.j = b.j{}",
                if matches!(self, Self::PartitionedJoin) {
                    " WHERE id > 0"
                } else {
                    ""
                },
                if matches!(self, Self::BroadcastJoin) {
                    " ORDER BY p.id, b.id"
                } else {
                    ""
                }
            ),
            Self::Group => format!(
                "SELECT json_format(j), count(*) \
                 FROM (SELECT json_parse(txt) j FROM {CATALOG}.{DATABASE}.group_rows) g GROUP BY j"
            ),
            Self::Mark => format!(
                "SELECT p.id, json_parse(p.txt) IN \
                 (SELECT json_parse(txt) FROM {CATALOG}.{DATABASE}.mark_build) \
                 FROM {CATALOG}.{DATABASE}.probe p ORDER BY p.id"
            ),
        }
    }

    fn settings(self) -> Vec<String> {
        let mut settings = exchange_flow::settings(matches!(self, Self::PartitionedJoin), 120);
        settings.push("SET SESSION novarocks_pipeline_dop = 3".to_owned());
        settings
    }
}

impl Scenario for JsonRelationalKeys {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("json")
    }

    fn name(&self) -> &'static str {
        "query-lifecycle/json-relational-keys"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        let mut declaration =
            super::super::declarations::for_module("query_lifecycle", self.name(), true);
        declaration.impact.paths.extend(
            [
                "novarocks/sql/planner/**",
                "novarocks/sql/testkit/**",
                "novarocks/execution/kernel/**",
                "novarocks/scalar/functions/src/json_canonical*.rs",
                "novarocks/scalar/functions/src/builtin/json_canonical*.rs",
                "novarocks/scalar/functions/src/builtin/aggregate_any_value*.rs",
                "novarocks/type-contract/**",
                "novarocks/execution/local-compiler/**",
                "novarocks/execution/local-program/**",
                "novarocks/execution/physical-plan/**",
                "novarocks/execution/plan-codec/**",
                "novarocks/failpoint/**",
                "idl/novarocks/physical_package_v2.proto",
                "tests/system-test-runner/src/scenarios/json_membership.rs",
                "tests/system-test-runner/src/scenarios/json_membership/**",
                "tests/system-test-runner/src/scenarios/exchange_flow.rs",
            ]
            .into_iter()
            .map(str::to_owned),
        );
        declaration.basis = Some(
            "Fresh FE+3BE and private Hadoop Iceberg splits. Independently differing raw key routes and actual nonempty exchange handoffs tie each result to the original Tasks and backend processes.",
        );
        declaration
    }

    fn launch_config(&self, scenario_root: &Path) -> Result<crate::scenario::ScenarioLaunchConfig> {
        let mut config = connector_launch_config();
        for index in 0..WITNESS_BACKENDS {
            let log_dir = work_log_dir(scenario_root, index);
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
                "novarocks::query_work",
                "DEBUG",
            );
        }
        Ok(config)
    }

    fn test_session_plan(
        &self,
        _: &crate::scenario::ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        ensure!(
            cluster_size == WITNESS_BACKENDS,
            "JSON relation witnesses require 1FE+3BE"
        );
        let specs = Phase::ALL.into_iter().map(|phase| StatementSpec {
            sql: phase.sql(),
            faults: vec![],
            observations: (0..cluster_size)
                .flat_map(|index| {
                    [
                        ObservationAction::TaskProtocol,
                        ObservationAction::ExchangeSnapshot,
                    ]
                    .map(|action| (index, action.as_str(), None))
                })
                .collect(),
        });
        Ok(Some(self.intent.freeze(
            specs.collect(),
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let backend_count = context.handle().be_count();
        ensure!(
            backend_count == WITNESS_BACKENDS,
            "JSON relation witnesses require 1FE+3BE"
        );
        context.recheck_live_process_launch_identities()?;
        let pair = RawPair::choose(backend_count)?;
        let mut control =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let warehouse = create_warehouse(context, "json-relational-keys")?;
        create_catalog(&mut control, CATALOG, &warehouse)?;
        context.retain_artifacts();

        let primary = (|| -> Result<()> {
            seed(context, &mut control, &pair)?;
            let baseline = resource_snapshot(context)?;
            for (index, phase) in Phase::ALL.into_iter().enumerate() {
                let selected = self.intent.take(index)?;
                run_phase(context, selected, phase, &pair, &baseline)?;
            }
            Ok(())
        })();
        let mut cleanup = Ok(());
        for table in ["probe", "build", "group_rows", "mark_build"] {
            cleanup = combine(
                cleanup,
                control
                    .execute(format!("DROP TABLE IF EXISTS {CATALOG}.{DATABASE}.{table}"))
                    .map(|_| ())
                    .map_err(Into::into),
            );
        }
        cleanup = combine(
            cleanup,
            control
                .execute(format!("DROP SCHEMA IF EXISTS {CATALOG}.{DATABASE}"))
                .map(|_| ())
                .map_err(Into::into),
        );
        cleanup = combine(
            cleanup,
            control
                .execute(format!("DROP CATALOG {CATALOG}"))
                .map(|_| ())
                .map_err(Into::into),
        );
        combine(primary, cleanup)
    }
}

fn seed(context: &ScenarioContext, control: &mut SqlSession, pair: &RawPair) -> Result<()> {
    control.execute(format!("CREATE SCHEMA {CATALOG}.{DATABASE}"))?;
    for table in ["probe", "build", "group_rows", "mark_build"] {
        control.execute(format!(
            "CREATE TABLE {CATALOG}.{DATABASE}.{table} (id BIGINT, txt VARCHAR)"
        ))?;
    }
    // Each committed write is a separate Iceberg file. The partitioned join
    // selects only equivalent probes; the other probes retain the control row.
    let probes_per_file = MATCH_PROBES / 6;
    for file in 0..6 {
        let first = file * probes_per_file + 1;
        let rows = (first..first + probes_per_file)
            .map(|id| format!("({id}, '{}')", pair.left))
            .chain((file == 0).then_some("(0, '2')".to_owned()))
            .collect::<Vec<_>>()
            .join(",");
        control.execute(format!(
            "INSERT INTO {CATALOG}.{DATABASE}.probe VALUES {rows}"
        ))?;
    }
    let builds_per_file = MATCH_BUILDS / 3;
    for file in 0..3 {
        let first = file * builds_per_file + 1;
        let rows = (first..first + builds_per_file)
            .map(|id| format!("({id}, '{}')", pair.right))
            .collect::<Vec<_>>()
            .join(",");
        control.execute(format!(
            "INSERT INTO {CATALOG}.{DATABASE}.build VALUES {rows}"
        ))?;
    }
    // Separate the two spellings into two verified minimum-weight split
    // sources. Repetition favors local partial aggregation.
    for text in [pair.left, pair.right] {
        control.execute(format!(
            "INSERT INTO {CATALOG}.{DATABASE}.group_rows \
             SELECT sequential_number, '{text}' FROM TABLE(sequence(1,{GROUP_ROWS_PER_FILE}))"
        ))?;
    }
    let files = file_geometry(&control.execute(format!(
        "SELECT content,file_path,file_format,record_count,file_size_in_bytes \
         FROM {CATALOG}.{DATABASE}.\"group_rows$files\" ORDER BY file_path"
    ))?)?;
    retain(context, "json-relational-group-input-files.json", &files)?;
    ensure!(
        files.len() == 2
            && files.iter().all(|(content, _, format, rows, bytes)| {
                *content == 0
                    && format == "PARQUET"
                    && *rows == GROUP_ROWS_PER_FILE
                    && (1..=128 * 1024 * 1024 / 20).contains(bytes)
            }),
        "the two JSON spellings require exactly two equal-weight original Iceberg files: {files:?}"
    );
    // The only build file carries both the match and the NULL whose remote
    // arrival makes the control row's marker UNKNOWN.
    control.execute(format!(
        "INSERT INTO {CATALOG}.{DATABASE}.mark_build VALUES (1, '{}'), (2, NULL)",
        pair.right
    ))?;
    Ok(())
}

struct FixtureWork;
impl JsonWork for FixtureWork {
    type Reservation = ();

    fn step(&mut self) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn reserve(&mut self, _: usize) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn reserve_output(&mut self, _: usize) -> Result<(), KernelFailure> {
        Ok(())
    }
}

struct RawPair {
    left: &'static str,
    right: &'static str,
    left_json: Vec<u8>,
    right_json: Vec<u8>,
}

impl RawPair {
    fn choose(backends: usize) -> Result<Self> {
        let left = "1";
        let left_json = parse(left, &mut FixtureWork).context("encode original JSON probe")?;
        for right in ["1.0", "1.00", "1.000", "1.0000", "1.00000", "1.000000"] {
            let right_json =
                parse(right, &mut FixtureWork).context("encode original JSON build")?;
            if (2..=backends)
                .all(|count| raw_route(&left_json, count) != raw_route(&right_json, count))
            {
                return Ok(Self {
                    left,
                    right,
                    left_json,
                    right_json,
                });
            }
        }
        bail!("no declared equivalent pair distinguishes the possible distributed counts")
    }

    fn verify(&self, actual_count: usize) -> Result<serde_json::Value> {
        ensure!(
            actual_count > 1,
            "counterexample needs an actual distributed destination count"
        );
        let left = raw_route(&self.left_json, actual_count);
        let right = raw_route(&self.right_json, actual_count);
        ensure!(
            self.left_json != self.right_json && left != right,
            "the original representations would not distinguish actual {actual_count}-way routing"
        );
        Ok(json!({
            "destination_count":actual_count, "algorithm":HASH_V1,
            "left":{"text":self.left,"native":self.left_json,"raw_partition":left},
            "right":{"text":self.right,"native":self.right_json,"raw_partition":right},
        }))
    }
}

// Independent ExchangeV1 calculation for one ordinary byte-array key:
// its leaf byte hash, its byte carrier field hash, then the row combine.
fn raw_route(value: &[u8], destinations: usize) -> usize {
    const SEED: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x100000001b3;
    let leaf = value.iter().fold(SEED, |state, byte| {
        (state ^ u64::from(*byte)).wrapping_mul(PRIME)
    });
    let field = (SEED ^ leaf).wrapping_mul(PRIME);
    ((SEED ^ field).wrapping_mul(PRIME) as usize) % destinations
}

fn run_phase(
    context: &mut ScenarioContext,
    selected: SelectedStatement,
    phase: Phase,
    pair: &RawPair,
    baseline: &QueryExecutionResourceSnapshot,
) -> Result<()> {
    let name = phase.name();
    let settings = phase.settings();
    let plan = explain_with_settings(context, &selected.sql, &settings)?;
    let edges = match phase {
        Phase::PartitionedJoin => {
            plan.require_contract_text("HASH JOIN (PARTITIONED, LEFT OUTER)")?;
            let probe = plan.exact_join_receiver(true, false)?;
            let build = plan.exact_join_receiver(true, true)?;
            ensure!(
                probe.edge != build.edge
                    && probe.destination_fragment == build.destination_fragment,
                "partitioned join must own separate left and right edges on one destination stage"
            );
            for edge in [&probe, &build] {
                plan.require_edge_text(edge, HASH_V1)?;
                plan.require_edge_text(edge, "__json_join_key_")?;
            }
            vec![probe, build]
        }
        Phase::Group => {
            let edge = plan.partial_group_receiver()?;
            plan.require_edge_text(&edge, HASH_V1)?;
            plan.require_canonical_json_group_key(&edge)?;
            vec![edge]
        }
        Phase::BroadcastJoin | Phase::Mark => {
            let label = match phase {
                Phase::BroadcastJoin => "HASH JOIN (BROADCAST, LEFT OUTER)",
                Phase::Mark => "HASH JOIN (BROADCAST, NULL AWARE LEFT MARK)",
                _ => unreachable!(),
            };
            plan.require_contract_text(label)?;
            let edge = plan.exact_join_receiver(false, true)?;
            plan.require_edge_text(&edge, "distribution=broadcast, multiplicity=replicated")?;
            plan.require_probe_scan(&edge, "probe")?;
            let result = plan.joined_result_receiver(&edge)?;
            vec![edge, result]
        }
    };

    let (result, terminal) = observed_query(context, &selected, &settings)?;
    await_resource_convergence(context, baseline)?;
    context.recheck_live_process_launch_identities()?;
    let observed = Observed::from_logs(&backend_logs(context)?, &terminal)?;
    let row_count = result.rows.len();
    retain(
        context,
        &format!("json-relational-{name}-observed.json"),
        &json!({
            "statement":selected.sql, "settings":settings,
            "query_id":result.query_id, "pages":result.pages, "columns":result.columns,
            "rows":format!("{:?}",result.rows),
            "edges":edges, "observed":observed,
            "participations_converged":terminal.worker_participations_converged,
        }),
    )?;

    require_rows(phase, &result, pair)?;
    let (first, second) = match phase {
        Phase::PartitionedJoin => observed.join(&edges[0], &edges[1])?,
        Phase::Group => observed.group(&edges[0])?,
        Phase::BroadcastJoin => observed.broadcast(&edges[0], &edges[1], false)?,
        Phase::Mark => observed.broadcast(&edges[0], &edges[1], true)?,
    };
    let raw_counterexample = match phase {
        Phase::PartitionedJoin | Phase::Group => {
            Some(pair.verify(observed.actual_count(first.destination.stage))?)
        }
        Phase::BroadcastJoin | Phase::Mark => None,
    };
    let source_work = observed.require_work(&first.source.backend)?;
    let destination_work = observed.require_work(&first.destination.backend)?;
    let second_source_work = second
        .map(|handoff| observed.require_work(&handoff.source.backend))
        .transpose()?;
    let second_destination_work = second
        .map(|handoff| observed.require_work(&handoff.destination.backend))
        .transpose()?;
    let retained_mark_key = if matches!(phase, Phase::Mark) {
        Some(observed.mark_keys.iter().find(|key| {
            key.task == first.destination && key.account == destination_work.account && key.rows > 0
        }).context("remote complete mark lost its destination's original retained-key Work witness")?)
    } else {
        None
    };
    let delivery = observe_root_delivery_backing(context, &observed)?;
    retain(
        context,
        &format!("json-relational-{name}-witness.json"),
        &json!({
            "execution_id":observed.execution_id, "row_count":row_count,
            "edges":edges, "positive_data":[Some(first),second], "raw_counterexample":raw_counterexample,
            "client_root_delivery":delivery,
            "work":{"source":source_work,"destination":destination_work,"second_source":second_source_work,
                "second_destination":second_destination_work, "retained_mark_keys":retained_mark_key},
        }),
    )?;
    context.action(format!(
        "verified {name} on original execution {} and {} result rows",
        observed.execution_id, row_count
    ));
    Ok(())
}

fn observed_query(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    settings: &[String],
) -> Result<(StatementResult, QueryLifecycleStructuredSnapshot)> {
    let deadline = context.deadline();
    let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    for setting in settings {
        session.execute(setting)?;
    }
    let pending = session.submit(&selected.sql)?;
    let original_query = pending.query_id.clone();
    let cancel = pending.cancel_handle();
    let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
    let primary = match session.run_pending(pending) {
        Ok(result) => (|| {
            ensure!(
                result.query_id == original_query,
                "terminal page changed the original query"
            );
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
            ensure!(
                terminal.worker_participations_converged && terminal.failure_fact.is_none(),
                "original physical attempt did not converge successfully: {terminal:?}"
            );
            Ok((result, terminal))
        })(),
        Err(error) => combine(
            Err(error.into()),
            cancel.delete(deadline).map_err(Into::into),
        ),
    };
    combine(
        primary,
        context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline),
    )
}

struct BackendLog {
    process: String,
    managed: String,
    work: String,
}

fn work_log_dir(root: &Path, index: usize) -> PathBuf {
    root.join("work-logs").join(format!("be-{index}"))
}

fn backend_logs(context: &mut ScenarioContext) -> Result<Vec<BackendLog>> {
    let root = context.scenario_root().to_path_buf();
    let cluster = context.handle();
    (0..cluster.be_count())
        .map(|index| {
            // Exact test grants write Task and exchange observations to the
            // role's managed output. Work retirement uses the role's original
            // tracing writer in its private log directory.
            let work_path = work_log_dir(&root, index).join("novarocks.log");
            let work = fs::read_to_string(&work_path)
                .with_context(|| format!("read original BE Work at {}", work_path.display()))?;
            Ok(BackendLog {
                process: cluster.backend_process_id(index)?.to_string(),
                managed: cluster.be_log_contents(index)?,
                work,
            })
        })
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
struct Task {
    backend: String,
    stage: u64,
    id: u64,
}

impl Task {
    fn read(line: &str, role: &str, stage: &str, id: &str) -> Result<Self> {
        Ok(Self {
            backend: field(line, role)?.into(),
            stage: number(line, stage)?,
            id: number(line, id)?,
        })
    }

    fn display(&self, query_id: &str) -> String {
        format!(
            "{query_id}/stage-{}/task-{}@{}",
            self.stage, self.id, self.backend
        )
    }
}

#[derive(Debug, Serialize)]
struct Handoff {
    source: Task,
    destination: Task,
    edge: u32,
    source_fragment: u32,
    receiver_node: i32,
    driver: u64,
    binding_task_key: String,
    sender_ordinal: u64,
    rows: u64,
}

#[derive(Debug, Serialize)]
struct Work {
    backend: String,
    account: u64,
    committed_bytes: u64,
    peak_committed_bytes: u64,
    limit_bytes: u64,
}

/// The exact ClientRows Task and account observed when the result input sealed.
#[derive(Debug, Serialize)]
struct RootWork {
    task: Task,
    account: u64,
    limit_bytes: u64,
    before_committed_bytes: u64,
    after_committed_bytes: u64,
    end_sequence: u64,
}

#[derive(Debug, Serialize)]
struct RootDelivery {
    task: Task,
    account: u64,
    committed_at_scope_retirement: u64,
    // Process-wide, including earlier statements. A positive value cannot
    // identify the original Work account, and does not prove a live alias
    // for this Task.
    process_retired_delivery_records_after_convergence: Option<u64>,
    // True only when the process sample rules out all tracked retired
    // delivery backing. An account-specific last-alias event is unavailable.
    no_tracked_retired_delivery_backing: Option<bool>,
}

fn observe_root_delivery_backing(
    context: &mut ScenarioContext,
    observed: &Observed,
) -> Result<Vec<RootDelivery>> {
    const RETIRED: &str =
        "novarocks_backend_memory_delivery_records{state=\"retired_with_backing\"} ";
    ensure!(
        !observed.client_roots.is_empty(),
        "completed Trino result omitted its original ClientRows Work completion"
    );
    let mut delivery = Vec::new();
    for root in &observed.client_roots {
        let work = observed.require_work(&root.task.backend)?;
        let cluster = context.handle();
        let mut index = None;
        for original in 0..cluster.be_count() {
            if cluster.backend_process_id(original)?.to_string() == root.task.backend {
                index = Some(original);
                break;
            }
        }
        let index = index.context("actual ClientRows BE disappeared before delivery settlement")?;
        let sample = context.handle().backend_metrics_text(index)?;
        let records = sample
            .lines()
            .find_map(|line| line.strip_prefix(RETIRED))
            .map(str::parse::<u64>)
            .transpose()
            .context("read retired delivery records gauge")?;
        delivery.push(RootDelivery {
            task: root.task.clone(),
            account: root.account,
            committed_at_scope_retirement: work.committed_bytes,
            process_retired_delivery_records_after_convergence: records,
            no_tracked_retired_delivery_backing: records.filter(|&count| count == 0).map(|_| true),
        });
    }
    Ok(delivery)
}

#[derive(Debug, Serialize)]
struct MarkKey {
    task: Task,
    rows: u64,
    account: u64,
}

#[derive(Debug, Serialize)]
struct Observed {
    execution_id: String,
    tasks: BTreeSet<Task>,
    client_roots: Vec<RootWork>,
    handoffs: Vec<Handoff>,
    work: Vec<Work>,
    mark_keys: Vec<MarkKey>,
}

impl Observed {
    fn from_logs(logs: &[BackendLog], terminal: &QueryLifecycleStructuredSnapshot) -> Result<Self> {
        let query = QueryId::new(
            terminal.process_namespace as i64,
            terminal.local_sequence as i64,
        );
        let execution = format!("{}:{}:{}", query.high(), query.low(), terminal.attempt_id);
        let query_id = query.to_string();
        let attempt_id = terminal.attempt_id.to_string();
        let mut observed = Self {
            execution_id: execution.clone(),
            tasks: BTreeSet::new(),
            client_roots: vec![],
            handoffs: vec![],
            work: vec![],
            mark_keys: vec![],
        };

        for BackendLog {
            process,
            managed,
            work,
        } in logs
        {
            for line in managed
                .lines()
                .filter(|line| value(line, "execution_id") == Some(&execution))
            {
                if line.contains(TASK_CREATE_APPLIED) {
                    let task = Task::read(line, "backend", "stage", "task")?;
                    ensure!(
                        task.backend == *process && observed.tasks.insert(task),
                        "original Task creation did not identify one unique live BE and Task: {line}"
                    );
                } else if line.contains(ROOT_ASYNC_WORK_COMPLETED) {
                    let task = Task::read(line, "backend", "stage", "task")?;
                    let end_sequence = number(line, "end_sequence")?;
                    ensure!(
                        task.backend == *process
                            && value(line, "input_sealed") == Some("true")
                            && number(line, "after_produced")? == end_sequence,
                        "client result owner did not seal the original Task stream: {line}"
                    );
                    observed.client_roots.push(RootWork {
                        task,
                        end_sequence,
                        account: number(line, "account")?,
                        limit_bytes: number(line, "limit")?,
                        before_committed_bytes: number(line, "before_committed")?,
                        after_committed_bytes: number(line, "after_committed")?,
                    });
                } else if line.contains(EXCHANGE_SNAPSHOT)
                    && value(line, "event") == Some(EXCHANGE_SOURCE_HANDOFF)
                {
                    let source = Task::read(line, "source", "source_stage", "source_task")?;
                    let destination =
                        Task::read(line, "destination", "destination_stage", "destination_task")?;
                    let rows = number(line, "rows")?;
                    ensure!(
                        destination.backend == *process && rows > 0,
                        "exchange witness did not carry positive data at its original destination: {line}"
                    );
                    observed.handoffs.push(Handoff {
                        source,
                        destination,
                        rows,
                        edge: field(line, "edge")?.parse()?,
                        source_fragment: field(line, "source_fragment")?.parse()?,
                        receiver_node: field(line, "node_id")?.parse()?,
                        driver: number(line, "driver_id")?,
                        binding_task_key: field(line, "task_key")?.into(),
                        sender_ordinal: number(line, "sender_ordinal")?,
                    });
                }
            }
            // The managed stderr may mirror this tracing record. Only the
            // original Work file supplies the single retirement receipt.
            for line in work.lines().filter(|line| {
                line.contains(QUERY_WORK_RETIREMENT)
                    && value(line, "query") == Some(&query_id)
                    && value(line, "attempt") == Some(&attempt_id)
            }) {
                ensure!(
                    field(line, "backend")? == process,
                    "Work retirement did not identify its actual original backend"
                );
                observed.work.push(Work {
                    backend: process.clone(),
                    account: number(line, "account")?,
                    committed_bytes: number(line, "committed_bytes")?,
                    peak_committed_bytes: number(line, "peak_committed_bytes")?,
                    limit_bytes: number(line, "limit_bytes")?,
                });
            }
        }

        for BackendLog {
            process, managed, ..
        } in logs
        {
            for line in managed.lines().filter(|line| {
                line.contains(WRITER_DIAGNOSTIC)
                    && value(line, "event") == Some("join_build_keys_retained")
                    && value(line, "attempt") == Some(&attempt_id)
                    && value(line, "task").is_some_and(|task| task.starts_with(&query_id))
            }) {
                let task = observed
                    .tasks
                    .iter()
                    .find(|task| {
                        task.backend == *process
                            && value(line, "task") == Some(task.display(&query_id).as_str())
                    })
                    .context("retained mark key did not identify its exact original Task")?;
                observed.mark_keys.push(MarkKey {
                    task: task.clone(),
                    rows: number(line, "retained_rows")?,
                    account: number(line, "work_account")?,
                });
            }
        }

        ensure!(
            !observed.tasks.is_empty(),
            "no Task creation belongs to determined execution {execution}"
        );
        for root in &observed.client_roots {
            ensure!(
                observed.tasks.contains(&root.task),
                "ClientRows Work lost its original same-attempt Task: {root:?}"
            );
        }
        for handoff in &observed.handoffs {
            ensure!(
                observed.tasks.contains(&handoff.source)
                    && observed.tasks.contains(&handoff.destination),
                "positive exchange handoff lost the same-attempt source or destination Task: {handoff:?}"
            );
        }
        Ok(observed)
    }

    fn edge(&self, edge: &ExplainedReceiver) -> impl Iterator<Item = &Handoff> {
        let (identity, source, node) = (edge.edge, edge.source_fragment, edge.node);
        self.handoffs.iter().filter(move |handoff| {
            (handoff.edge, handoff.source_fragment, handoff.receiver_node)
                == (identity, source, node)
        })
    }

    fn join(
        &self,
        probe: &ExplainedReceiver,
        build: &ExplainedReceiver,
    ) -> Result<(&Handoff, Option<&Handoff>)> {
        for left in self.edge(probe) {
            if let Some(right) = self.edge(build).find(|right| {
                left.destination == right.destination && left.source.backend != right.source.backend
            }) {
                return Ok((left, Some(right)));
            }
        }
        bail!(
            "equivalent values from distinct probe/build BEs never handed off to the same actual join Task"
        )
    }

    fn group(&self, edge: &ExplainedReceiver) -> Result<(&Handoff, Option<&Handoff>)> {
        for left in self.edge(edge) {
            if let Some(right) = self.edge(edge).find(|right| {
                left.destination == right.destination && left.source.backend != right.source.backend
            }) {
                return Ok((left, Some(right)));
            }
        }
        bail!(
            "two local partials from distinct BEs never handed off to the same actual final-group Task"
        )
    }

    fn broadcast(
        &self,
        build: &ExplainedReceiver,
        result: &ExplainedReceiver,
        mark: bool,
    ) -> Result<(&Handoff, Option<&Handoff>)> {
        for input in self.edge(build) {
            if input.source.backend != input.destination.backend
                && (!mark || input.rows == 2)
                && let Some(output) = self
                    .edge(result)
                    .find(|out| out.source == input.destination)
            {
                // Both LEFT OUTER and LeftMark emit a row only after a probe.
                // Match the computed result stream to the exact original
                // Task that received the remote build's DATA.
                return Ok((input, Some(output)));
            }
        }
        bail!(
            "remote nonempty broadcast build never reached an actual Task that produced probe rows"
        )
    }

    fn actual_count(&self, stage: u64) -> usize {
        self.tasks.iter().filter(|task| task.stage == stage).count()
    }

    fn require_work(&self, backend: &str) -> Result<&Work> {
        let mut work = self.work.iter().filter(|work| work.backend == backend);
        let original = work
            .next()
            .with_context(|| format!("original participating {backend} omitted Work retirement"))?;
        ensure!(
            work.next().is_none()
                && original.account > 0
                && (1..=original.limit_bytes).contains(&original.peak_committed_bytes)
                && original.committed_bytes <= original.peak_committed_bytes,
            "original Work failed to demonstrate live charging and its balance at retirement: {original:?}"
        );
        // Scope retirement fences active work. Memory keeps the charge for
        // actual backing until its final owner releases it.
        for root in self
            .client_roots
            .iter()
            .filter(|root| root.task.backend == backend)
        {
            ensure!(
                root.account == original.account
                    && root.limit_bytes == original.limit_bytes
                    && root.before_committed_bytes.max(root.after_committed_bytes)
                        <= original.peak_committed_bytes,
                "ClientRows completion and Work retirement disagree: {root:?}, {original:?}"
            );
        }
        Ok(original)
    }
}

fn value<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    line.split_ascii_whitespace().find_map(|token| {
        let (name, value) = token.split_once('=')?;
        (name == key).then_some(value.trim_matches('"'))
    })
}

fn field<'a>(line: &'a str, key: &str) -> Result<&'a str> {
    value(line, key).with_context(|| format!("observation omitted {key}: {line}"))
}

fn number(line: &str, key: &str) -> Result<u64> {
    field(line, key)?
        .parse()
        .with_context(|| format!("invalid observation field {key}: {line}"))
}

fn require_rows(phase: Phase, result: &StatementResult, pair: &RawPair) -> Result<()> {
    use TrinoValue::{Boolean, Integer, Null, Text};
    match phase {
        Phase::PartitionedJoin | Phase::BroadcastJoin => {
            require_result_types(result, &["bigint", "bigint", "varchar", "varchar"])?;
            let mut seen = BTreeSet::new();
            for row in &result.rows {
                match row.as_slice() {
                    [
                        Integer(left),
                        Integer(right),
                        Text(left_text),
                        Text(right_text),
                    ] if (1..=MATCH_PROBES).contains(left)
                        && (1..=MATCH_BUILDS).contains(right)
                        && left_text == pair.left
                        && right_text == pair.right =>
                    {
                        ensure!(
                            seen.insert((*left, *right)),
                            "duplicate matching left/right source row: {row:?}"
                        );
                    }
                    [Integer(0), Null, Text(left_text), Null]
                        if matches!(phase, Phase::BroadcastJoin) && left_text == "2" =>
                    {
                        ensure!(seen.insert((0, 0)), "duplicate NULL-extended result");
                    }
                    _ => {
                        bail!("unexpected stable join source IDs or original JSON payload: {row:?}")
                    }
                }
            }
            ensure!(
                seen.len()
                    == (MATCH_PROBES * MATCH_BUILDS) as usize
                        + usize::from(matches!(phase, Phase::BroadcastJoin)),
                "join result dropped one or more original pairs: {}",
                seen.len()
            );
        }
        Phase::Group => {
            require_result_types(result, &["varchar", "bigint"])?;
            ensure!(
                matches!(result.rows.as_slice(), [row] if
                matches!(row.as_slice(), [Text(text), Integer(count)]
                    if *count == 2 * GROUP_ROWS_PER_FILE && (text == pair.left || text == pair.right))),
                "local partials did not merge into one group with an original representative: {:?}",
                result.rows
            );
        }
        Phase::Mark => {
            require_result_types(result, &["bigint", "boolean"])?;
            let mut ids = BTreeSet::new();
            for row in &result.rows {
                match row.as_slice() {
                    [Integer(id), Boolean(true)] if (1..=MATCH_PROBES).contains(id) => {
                        ensure!(ids.insert(*id), "duplicate matching mark probe")
                    }
                    [Integer(0), Null] => ensure!(ids.insert(0), "duplicate UNKNOWN mark probe"),
                    _ => bail!(
                        "remote build did not supply the original match/NULL truth values: {row:?}"
                    ),
                }
            }
            ensure!(
                ids.len() == (MATCH_PROBES + 1) as usize,
                "complete mark lost one or more probes"
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_relational_keys_independent_raw_routing_example() {
        let pair = RawPair::choose(3).expect("the fixture distinguishes both candidate fanouts");
        pair.verify(2).unwrap();
        pair.verify(3).unwrap();
        assert!(pair.verify(1).is_err());
    }

    #[test]
    fn json_relational_keys_positive_receiver_requires_actual_attempt_and_both_tasks() {
        let terminal = QueryLifecycleStructuredSnapshot {
            execution_id: None,
            process_namespace: u64::MAX,
            local_sequence: 9,
            attempt_id: 2,
            failure_fact: None,
            failure_detail: None,
            failure_site: None,
            worker_participations_converged: true,
            runtime_filter: novarocks_cluster_harness::RuntimeFilterTerminalRollup::Unavailable {
                reason: novarocks_cluster_harness::RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
            },
        };
        let retirement = format!(
            "{QUERY_WORK_RETIREMENT} query={} attempt=2 backend=b account=56 committed_bytes=1504 peak_committed_bytes=1922396 limit_bytes=3913788948",
            QueryId::new(-1, 9)
        );
        let source = BackendLog {
            process: "a".into(),
            managed: format!("{TASK_CREATE_APPLIED} execution_id=-1:9:2 stage=6 task=3 backend=a"),
            work: String::new(),
        };
        let destination = BackendLog {
            process: "b".into(),
            managed: format!(
                "{TASK_CREATE_APPLIED} execution_id=-1:9:2 stage=9 task=4 backend=b\n\
            {EXCHANGE_SNAPSHOT} event=source_data_handoff execution_id=-1:9:1 edge=11 source_fragment=2 source=a source_stage=6 source_task=3 destination=b destination_stage=9 destination_task=4 node_id=2 driver_id=1 task_key=b-4 sender_ordinal=0 rows=999\n\
            {EXCHANGE_SNAPSHOT} event=source_data_handoff execution_id=-1:9:2 edge=11 source_fragment=2 source=a source_stage=6 source_task=3 destination=b destination_stage=9 destination_task=4 node_id=2 driver_id=1 task_key=b-4 sender_ordinal=0 rows=2\n{retirement}"
            ),
            work: retirement.clone(),
        };
        let mut logs = [source, destination];
        let actual = Observed::from_logs(&logs, &terminal).unwrap();
        assert_eq!(actual.work.len(), 1);
        assert_eq!(actual.require_work("b").unwrap().account, 56);
        assert_eq!(actual.handoffs.len(), 1);
        assert_eq!(actual.handoffs[0].rows, 2);
        assert_eq!(actual.actual_count(9), 1);
        let mut expected = ExplainedReceiver {
            destination_fragment: 1,
            node: 2,
            edge: 11,
            source_fragment: 2,
        };
        assert_eq!(actual.edge(&expected).count(), 1);
        expected.edge = 12;
        assert_eq!(actual.edge(&expected).count(), 0);

        logs[1].work.push_str(&format!("\n{retirement}"));
        let repeated = Observed::from_logs(&logs, &terminal).unwrap();
        assert_eq!(repeated.work.len(), 2);
        assert!(repeated.require_work("b").is_err());

        let destination = BackendLog {
            process: "b".into(),
            managed: format!(
                "{TASK_CREATE_APPLIED} execution_id=-1:9:2 stage=9 task=4 backend=b\n\
            {EXCHANGE_SNAPSHOT} event=source_data_handoff execution_id=-1:9:2 edge=11 source_fragment=2 source=a source_stage=6 source_task=3 destination=b destination_stage=9 destination_task=4 node_id=2 driver_id=1 task_key=b-4 sender_ordinal=0 rows=2"
            ),
            work: String::new(),
        };
        assert!(Observed::from_logs(&[destination], &terminal).is_err());
    }

    #[test]
    fn json_relational_keys_retained_work_keeps_bounds_and_exact_client_root() {
        let task = Task {
            backend: "client-root".into(),
            stage: 1,
            id: 2,
        };
        let mut observed = Observed {
            execution_id: "1:9:2".into(),
            tasks: BTreeSet::from([task.clone()]),
            client_roots: vec![],
            handoffs: vec![],
            work: vec![Work {
                backend: task.backend.clone(),
                account: 3,
                committed_bytes: 3668,
                peak_committed_bytes: 450_000,
                limit_bytes: 100_000_000,
            }],
            mark_keys: vec![],
        };
        assert_eq!(
            observed
                .require_work(&task.backend)
                .unwrap()
                .committed_bytes,
            3668
        );
        observed.work[0].committed_bytes = 450_001;
        assert!(observed.require_work(&task.backend).is_err());
        observed.work[0].committed_bytes = 3668;
        observed.work[0].peak_committed_bytes = 0;
        assert!(observed.require_work(&task.backend).is_err());
        observed.work[0].peak_committed_bytes = 450_000;
        observed.client_roots.push(RootWork {
            task: task.clone(),
            account: 3,
            limit_bytes: 100_000_000,
            before_committed_bytes: 11_000,
            after_committed_bytes: 22_000,
            end_sequence: 4,
        });
        assert_eq!(
            observed
                .require_work(&task.backend)
                .unwrap()
                .committed_bytes,
            3668
        );
        observed.client_roots[0].account = 4;
        assert!(observed.require_work(&task.backend).is_err());
    }
}
