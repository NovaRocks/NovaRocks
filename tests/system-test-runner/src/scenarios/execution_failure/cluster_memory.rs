// SPDX-License-Identifier: Apache-2.0

//! Public SQL, current Worker reports and the authorized coordinator round
//! are separate observations. The checker does not call the FE selector.

use super::{
    BACKENDS, QueryLifecycleStatementObservation, SelectedStatement, SqlIntentOwner, SqlSession,
    StatementResult, TrinoValue, assert_healthy_terminal, await_resource_convergence,
    cluster_memory_limits as limits, cluster_memory_pressure as pressure, observed_statement,
    resource_snapshot, single_attempt, terminal_json, write_artifact,
};
use crate::actors::sql::expect_update_count;
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation,
};
use crate::scenarios::{
    declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST},
    paimon::scan_statement_actor::combine,
    rpc::{authorization_header, raw_unary_until},
    static_catalog_placement::StaticRestCatalogs,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    RoleFile, RoleTarget, TestClusterOwner, preconfigured_catalog::PreparedRoleCatalogDirectory,
    process_resources::recheck_process_launch_identity, test_sessions::ClusterTestSessionPlan,
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::QueryId;
use novarocks_observation_markers::CLUSTER_MEMORY_ROUND;
use novarocks_rpc_codec::{TransportMessageLimits, memory_info::MemoryInfoRequest, rpc::RpcMethod};
use novarocks_test_trino_client::{
    CancelHandle, StatementDetailHandle, StatementDetailView, StatementFailure,
};
use serde_json::{Value, json};
use std::{
    num::NonZeroUsize,
    path::Path,
    thread,
    time::{Duration, Instant},
};

const CATALOGS: [&str; 3] = ["memory_a", "memory_b", "memory_c"];
const MIB: u64 = 1 << 20;
const ROWS: i64 = 48;
const DEFAULT_USER: u64 = 20 << 30;
const DEFAULT_TOTAL: u64 = 40 << 30;

mod budget;
mod control;
#[path = "pool_arbitration.rs"]
mod pool_arbitration;
#[path = "pool_drain.rs"]
mod pool_drain;
mod probe;
mod ranking;
use crate::scenarios::sql_execution_controls::MemorySchedule;
pub(super) use budget::UNIT_BYTES;
use novarocks_dev_controls::memory::{
    MemoryPoint, PagePlan, ProbePlan, ProbeStep, Signal, TaskHold,
};
#[path = "process_memory.rs"]
mod process_memory;
use probe::Layout;
pub(super) use probe::Probe;

/// Ordered-input scenarios fill the same worker pool with the original
/// memory schedule. Only the selected receiving Worker needs the ballast.
pub(in crate::scenarios) fn exchange_memory_layout() -> (u64, u64, u64, u64) {
    let Layout(process, headroom, per_query) = budget::LAYOUT;
    (process, headroom, per_query, UNIT_BYTES)
}

pub(in crate::scenarios) const EXCHANGE_BUDGET_INPUTS: [&str; 2] = [file!(), budget::INPUT];

pub(super) struct ClusterMemory {
    probe: Option<Probe>,
    pressure: bool,
    catalogs: StaticRestCatalogs,
    intent: SqlIntentOwner,
    receivers: crate::scenarios::direct_execution_controls::DirectIntentOwner,
}

impl ClusterMemory {
    pub(super) fn new(pressure: bool) -> Self {
        Self {
            pressure,
            probe: None,
            catalogs: Default::default(),
            intent: Default::default(),
            receivers: Default::default(),
        }
    }
}

impl Scenario for ClusterMemory {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "query.memory",
            secondary: if self.probe == Some(Probe::Drain) {
                &["trino.protocol", "exchange.flow"]
            } else if self.probe.is_some() {
                &["trino.protocol", "query.recovery"]
            } else if self.pressure {
                &["trino.protocol"]
            } else {
                &["trino.protocol", "sql.session"]
            },
        }
    }
    fn name(&self) -> &'static str {
        if let Some(probe) = self.probe {
            probe.name()
        } else if self.pressure {
            "execution-failure/cluster-memory-pressure"
        } else {
            "execution-failure/cluster-memory-limits"
        }
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = if let Some(probe) = self.probe {
            probe.declaration()
        } else if self.pressure {
            pressure::declaration()
        } else {
            limits::declaration()
        };
        declaration
            .owned_inputs
            .extend(ScenarioDeclaration::container(file!()).owned_inputs);
        declaration
            .owned_inputs
            .extend(ranking::declaration().owned_inputs);
        for path in [budget::INPUT, control::INPUT] {
            declaration
                .owned_inputs
                .extend(ScenarioDeclaration::container(path).owned_inputs);
        }
        declaration
            .with_workers(BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "Bind the original statements to Task admission and cluster memory observations",
            ))
    }
    fn memory_trial_inputs(&self) -> Result<Vec<(&'static str, u64)>> {
        let Some(probe) = self.probe else {
            return Ok(vec![
                ("Worker working sets", 3 * UNIT_BYTES),
                ("coordinator and client", UNIT_BYTES),
            ]);
        };
        let schedule = control::probe_plan(&probe.loads())?;
        // Page actions are serialized. Keep the maximum footprint, including
        // the private descriptors and the original work still owned on exit.
        let pages = schedule
            .pages
            .iter()
            .map(|(p, _)| p.budget_bytes)
            .max()
            .unwrap_or(0);
        let (worker, protocol, client, creates) = match probe {
            Probe::Drain => {
                // Key, escaped wire and materialized rows can coexist.
                let rows = 3 * budget::KEYS;
                (
                    UNIT_BYTES,
                    rows * (64 * 6 + 24),
                    rows * (64 + 2 * std::mem::size_of::<TrinoValue>() as u64),
                    budget::CREATES_MB * MIB,
                )
            }
            Probe::Process { .. } => {
                let payload = (3 * ROWS as u64 + 1) * MIB;
                (payload, payload + 5 * MIB, payload, 0)
            }
            Probe::Arbitration { .. } => (UNIT_BYTES, 0, 0, 0),
        };
        Ok(vec![
            ("physical pages and descriptors", pages),
            ("Worker A", worker),
            ("Worker B", UNIT_BYTES),
            ("Worker C", UNIT_BYTES),
            ("request copies and concurrent creates", creates),
            ("coordinator and response", UNIT_BYTES + protocol),
            ("materialized client rows", client),
        ])
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let catalogs = CATALOGS
            .iter()
            .map(|name| self.catalogs.catalog(root, deadline, name, name))
            .collect::<Result<Vec<_>>>()?;
        let fe = PreparedRoleCatalogDirectory::prepare(&root.join("catalogs-fe"), &catalogs)?;
        let mut launch = ScenarioLaunchConfig::default();
        let overlay = &mut launch.config_overlay;
        fe.apply_to_overlay(overlay, RoleTarget::Fe);
        for (index, catalog) in catalogs.iter().enumerate() {
            let target = RoleTarget::Be(index);
            let be = PreparedRoleCatalogDirectory::prepare(
                &root.join(format!("catalogs-be-{index}")),
                std::slice::from_ref(catalog),
            )?;
            be.apply_to_overlay(overlay, target);
            let layout = match self.probe {
                None => budget::LAYOUT,
                Some(probe) if index == 0 => probe.layout(),
                Some(Probe::Drain) if index == 1 => pool_drain::CORRECTION,
                _ => Layout(512, 64, 256),
            };
            if self.probe == Some(Probe::Drain) {
                overlay.set(
                    target,
                    RoleFile::Config,
                    "exchange.max-buffer-size",
                    format!("{}MB", budget::WINDOW / MIB),
                );
                overlay.set(target, RoleFile::Config, "sink.max-buffer-size", "1MB");
            }
            overlay.set(
                target,
                RoleFile::Sidecar,
                "novarocks.runtime.pipeline-exec-thread-pool-thread-num",
                if self.probe.is_some() { "8" } else { "4" },
            );
            overlay.set(
                target,
                RoleFile::Sidecar,
                "novarocks.runtime.mem-limit",
                format!("{}M", layout.0),
            );
            overlay.set(
                target,
                RoleFile::Config,
                "memory.heap-headroom-per-node",
                format!("{}MB", layout.1),
            );
            overlay.set(
                target,
                RoleFile::Config,
                "query.max-memory-per-node",
                format!("{}MB", layout.2),
            );
        }
        Ok(launch)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        if let Some(probe) = self.probe {
            let schedule = control::probe_plan(&probe.loads())?;
            return self
                .intent
                .freeze_memory(
                    probe.statements(),
                    &schedule,
                    (probe == Probe::Drain).then_some(&self.receivers),
                    size,
                    deadline,
                )
                .map(Some);
        }
        let queries = if self.pressure {
            pressure::queries()
        } else {
            limits::queries()
        };
        let mut statements: Vec<_> = queries
            .iter()
            .map(|sql| {
                let mut statement = observed_statement(sql);
                if self.pressure {
                    statement.observations.push((
                        0,
                        novarocks_observation_markers::ObservationAction::ExchangeSnapshot.as_str(),
                        None,
                    ));
                }
                statement
            })
            .collect();
        if self.pressure {
            // Bound separately to place the first original. It never takes
            // part in the probe grant.
            statements.push(observed_statement("SELECT 484"));
        }
        Ok(Some(self.intent.freeze_memory(
            statements,
            &control::cluster_plan(self.pressure),
            None,
            size,
            deadline,
        )?))
    }
    fn teardown(&self) -> Result<()> {
        self.catalogs.shutdown()
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let workers = processes(context)?;
        let config: Value =
            serde_json::from_slice(context.effective_launch_config_evidence().artifact_bytes())?;
        let mut pools = Vec::new();
        let mut node_limits = Vec::new();
        for role in config["semantics"]["roles"]
            .as_array()
            .context("missing role reports")?
        {
            if role["role"] != "worker" {
                continue;
            }
            let rows = role["effective_config"]["roles"][0]["properties"]
                .as_array()
                .context("missing worker properties")?;
            let property = |key: &str| {
                rows.iter()
                    .find(|r| r["key"] == key)
                    .context("worker memory property missing")
            };
            pools.push(
                property("novarocks.effective.memory.pool-capacity-bytes")?["value"]["text"]
                    .as_str()
                    .context("pool capacity")?
                    .parse::<u64>()?,
            );
            node_limits.push(
                property("query.max-memory-per-node")?["protection"]["actual"]["bytes"]
                    .as_u64()
                    .context("per-node query memory limit")?,
            );
        }
        ensure!(pools.len() == BACKENDS, "incomplete worker memory config");
        write_artifact(
            context,
            "effective-memory.json",
            &json!({"pools":pools,"node_limits":node_limits,"workers":workers.iter().map(ToString::to_string).collect::<Vec<_>>()}),
        )?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let check = Check {
            workers,
            pools,
            node_limits,
        };
        if let Some(probe) = self.probe {
            return probe.run(&check, &self.intent, &self.receivers, context, &mut session);
        }
        let input = (1..=ROWS)
            .map(|row| format!("({row},64)"))
            .collect::<Vec<_>>()
            .join(", ");
        for catalog in CATALOGS {
            session.execute(format!("CREATE SCHEMA {catalog}.ns"))?;
            session.execute(format!(
                "CREATE TABLE {catalog}.ns.input (row_no INTEGER, width BIGINT)"
            ))?;
            expect_update_count(
                &session.execute(format!("INSERT INTO {catalog}.ns.input VALUES {input}"))?,
                ROWS as u64,
            )?;
        }
        crate::scenarios::warm_memory(context, "memory_a.ns.input", "row_no", ROWS)?;
        let baseline = resource_snapshot(context)?;

        let result = (|| {
            if self.pressure {
                // The first original may hold memory on A alone, so its
                // gather must run there as well.
                probe::place_next_singleton(
                    context,
                    &mut session,
                    &check.workers,
                    0,
                    self.intent.take(2)?,
                )?;
                check.exercise(
                    context,
                    &self.intent,
                    0,
                    vec![self.intent.take(0)?, self.intent.take(1)?],
                    Case::Pressure,
                )?;
            } else {
                for (i, case) in [Case::User, Case::Total, Case::Success]
                    .into_iter()
                    .enumerate()
                {
                    check.exercise(context, &self.intent, i, vec![self.intent.take(i)?], case)?;
                }
            }
            let result = session.execute("SELECT 484")?;
            ensure!(
                result.rows == [vec![TrinoValue::Integer(484)]],
                "follow-up query changed"
            );
            ensure!(
                processes(context)? == check.workers,
                "cluster changed after pressure"
            );
            Ok(())
        })();
        combine(result, await_resource_convergence(context, &baseline))
    }
}

fn processes(context: &mut ScenarioContext) -> Result<Vec<WorkerProcessId>> {
    let (fe, bes) = context.process_launch_identities();
    recheck_process_launch_identity(fe)?;
    ensure!(bes.len() == BACKENDS, "expected 1FE+3BE");
    for be in bes {
        recheck_process_launch_identity(be)?;
    }
    (0..BACKENDS)
        .map(|index| context.handle().worker_process_id(index))
        .collect()
}

struct Check {
    workers: Vec<WorkerProcessId>,
    pools: Vec<u64>,
    node_limits: Vec<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    Pressure,
    User,
    Total,
    Success,
}

struct Client {
    selected: SelectedStatement,
    observation: QueryLifecycleStatementObservation,
    cancel: CancelHandle,
    detail: StatementDetailHandle,
    reader: thread::JoinHandle<(Result<StatementResult, StatementFailure>, Value)>,
}

impl Client {
    fn start(context: &mut ScenarioContext, selected: SelectedStatement) -> Result<Self> {
        let deadline = context.deadline();
        let session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        let pending = session.submit(&selected.sql)?;
        let cancel = pending.cancel_handle();
        let Some(detail) = pending.submission_observation().detail.cloned() else {
            return combine(
                Err(anyhow::anyhow!("missing original infoUri")),
                cancel.delete(deadline).map_err(Into::into),
            );
        };
        let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
        let reader = thread::spawn(move || {
            let mut trace = Value::Null;
            let result = pending
                .run_observed(deadline, |t| trace = json!(t))
                .map(|(result, _)| result);
            (result, trace)
        });
        Ok(Self {
            selected,
            observation,
            cancel,
            detail,
            reader,
        })
    }
    fn finish(
        self,
        context: &mut ScenarioContext,
        case: Case,
        index: usize,
        expected_failure: bool,
        record: &mut Value,
        aborting: bool,
    ) -> Result<QueryId> {
        let deadline = context.deadline();
        let cancel = if aborting && !self.reader.is_finished() {
            self.cancel.delete(deadline).map_err(anyhow::Error::from)
        } else {
            Ok(())
        };
        let observed = (|| {
            let (result, trace) = self
                .reader
                .join()
                .map_err(|_| anyhow::anyhow!("cluster memory SQL reader panicked"))?;
            *record =
                json!({"sql":self.selected.sql,"client":self.detail.query_id(),"trace":trace});

            let stats = match &result {
                Err(StatementFailure::Trino(error)) => {
                    record["error"] = json!(error);
                    error.terminal_stats.as_deref()
                }
                Ok(result) => {
                    record["rows"] = json!(format!("{:?}", result.rows));
                    result.terminal_stats.as_ref()
                }
                Err(error) => anyhow::bail!("client did not receive a terminal page: {error:?}"),
            };
            let stats = stats.context("missing original terminal observation")?;
            ensure!(
                stats.query_id == self.detail.query_id(),
                "terminal query identity changed"
            );
            record["terminal_stats"] = json!(stats.raw_stats);
            if aborting {
                anyhow::bail!("client settled after probe failure: {}", record["error"]);
            }
            if expected_failure {
                let error = match result {
                    Err(StatementFailure::Trino(error)) => error,
                    other => anyhow::bail!("expected {case:?} failure: {other:?}"),
                };
                let (code,name,message)=match case {
                    Case::Pressure=>(131076,"CLUSTER_OUT_OF_MEMORY","Query killed because the cluster is out of memory. Please try again in a few minutes.".to_owned()),
                    Case::User|Case::Total=>{
                        let reason=if case==Case::User {"user"}else{"total"};
                        (131073,"EXCEEDED_GLOBAL_MEMORY_LIMIT",limits::message(reason))
                    }
                    Case::Success=>unreachable!(),
                };
                ensure!(
                    error.error_code == code
                        && error.error_name == name
                        && error.error_type == "INSUFFICIENT_RESOURCES"
                        && error.message == message,
                    "unexpected terminal error for {case:?}: {error:?}"
                );
                let body = self
                    .detail
                    .get(StatementDetailView::Full, deadline)
                    .map_err(|error| anyhow::anyhow!("read original detail: {error:?}"))?;
                let info: Value = serde_json::from_slice(&body)?;
                record["detail"] = info;
                let info = &record["detail"];
                ensure!(
                    info["queryId"] == self.detail.query_id()
                        && info["errorCode"]
                            == json!({"code":code,"name":name,"type":"INSUFFICIENT_RESOURCES"})
                        && info["failureInfo"]["message"] == message,
                    "original detail did not retain the terminal failure"
                );
            } else {
                let result = result?;
                ensure!(
                    result.is_result_set()
                        && result.rows
                            == [vec![TrinoValue::Integer(
                                if case == Case::Pressure && index == 0 {
                                    ROWS
                                } else {
                                    ROWS * 3
                                }
                            )]],
                    "incomplete or incorrect surviving result: {:?}",
                    result.rows
                );
            }
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(
                    &self.observation,
                    !expected_failure,
                    deadline,
                )?;
            record["terminal"] = terminal_json(&terminal);
            if !expected_failure {
                assert_healthy_terminal(&terminal)?;
            }
            ensure!(
                terminal.attempt_id == 1 && terminal.worker_node_executions_converged,
                "terminal did not converge on the original attempt"
            );
            let count = if case == Case::Pressure && index == 0 {
                1
            } else {
                BACKENDS
            };
            for node in 0..count {
                let binding = single_attempt::participant(context, &self.selected, node)?
                    .with_context(|| format!("missing original Task on BE[{node}]"))?;
                single_attempt::check_binding(&binding, &terminal)?;
            }
            Ok(QueryId::new(
                terminal.process_namespace as i64,
                i64::try_from(terminal.local_sequence)?,
            ))
        })();
        let settled = combine(observed, cancel);
        combine(
            settled,
            context
                .handle()
                .drain_query_lifecycle_statement_binding(&self.observation, deadline),
        )
    }
}

fn query_key(query: QueryId) -> Value {
    json!([query.high(), query.low()])
}

fn rounds(context: &mut ScenarioContext) -> Result<Vec<Value>> {
    let log = context.handle().fe_log_contents()?;
    observations(probe::stream(&log, false)?, CLUSTER_MEMORY_ROUND)
}
fn observations(log: &str, marker: &str) -> Result<Vec<Value>> {
    let mut rounds = Vec::new();
    for line in log.lines().filter(|l| l.contains(marker)) {
        let Some(hex) = line
            .split_ascii_whitespace()
            .find_map(|part| part.strip_prefix("evidence_hex="))
        else {
            continue;
        };
        ensure!(
            hex.is_ascii() && hex.len() % 2 == 0,
            "truncated memory observation"
        );
        let bytes = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
            .collect::<Result<Vec<_>, _>>()?;
        rounds.push(serde_json::from_slice(&bytes)?);
    }
    Ok(rounds)
}

impl Check {
    fn read(
        &self,
        context: &mut ScenarioContext,
        origin: Instant,
        records: &mut Vec<Value>,
    ) -> Result<()> {
        let deadline = context.deadline();
        let mut nodes = Vec::new();
        let before = origin.elapsed().as_micros() as u64;
        for (index, &process) in self.workers.iter().enumerate() {
            let handle = context.handle();
            let authorization = authorization_header(&handle.rpc_probe_trust()?)?;
            let connector = handle.rpc_probe_connector(
                handle.rpc_be_control_endpoint(index)?,
                handle.rpc_trust_mode(),
            )?;
            let request = MemoryInfoRequest::new(
                process,
                NonZeroUsize::new(TransportMessageLimits::DEFAULT.control_response_max_bytes)
                    .unwrap(),
            );
            let start = origin.elapsed().as_micros() as u64;
            let response = raw_unary_until(
                connector,
                RpcMethod::GetMemoryInfo.contract().path,
                &authorization,
                request.to_proto(),
                deadline,
            )
            .and_then(|raw| Ok(request.decode(raw)?));
            let ended = origin.elapsed().as_micros() as u64;
            match response {
                Ok(info) => {
                    let balances: Vec<_> = info
                        .balances
                        .iter()
                        .map(|(q, bytes)| json!([q.high(), q.low(), bytes]))
                        .collect();
                    nodes.push(json!({"process":process.to_string(),"capacity":info.capacity_bytes,"accounted":info.accounted_bytes,
                        "residual":info.residual_bytes,"balances":balances,"usable":true,"start_us":start,"end_us":ended}));
                }
                Err(error) => {
                    nodes.push(json!({"process":process.to_string(),"error":error.to_string(),"start_us":start,"end_us":ended}));
                    records.push(json!({"nodes":nodes,"start_us":before,"end_us":ended}));
                    return Err(error.context("read independent Worker memory"));
                }
            }
        }
        records.push(
            json!({"nodes":nodes,"start_us":before,"end_us":origin.elapsed().as_micros() as u64}),
        );
        Ok(())
    }
}

fn report_full(node: &Value, configured: u64) -> Result<bool> {
    let capacity = node["capacity"]
        .as_u64()
        .context("missing effective capacity")?;
    ensure!(
        capacity <= configured,
        "Worker capacity exceeds the configured pool"
    );
    Ok(
        i128::from(node["accounted"].as_i64().context("signed pool usage")?)
            >= i128::from(capacity),
    )
}

#[test]
fn each_worker_report_uses_its_own_signed_usage_and_effective_capacity() {
    let gib = 1_u64 << 30;
    let usage = 19 * gib / 2;
    let open = json!({"capacity":10*gib,"accounted":usage});
    let full = json!({"capacity":17*gib/2,"accounted":usage});
    for (first, second, expected) in [(&open, &full, false), (&full, &open, true)] {
        assert_eq!(report_full(first, 10 * gib).unwrap(), expected);
        assert_eq!(report_full(second, 10 * gib).unwrap(), !expected);
    }
    assert!(report_full(&json!({"capacity":11*gib,"accounted":usage}), 10 * gib).is_err());
    assert!(!report_full(&json!({"capacity":0,"accounted":-1}), 10 * gib).unwrap());
    assert!(report_full(&json!({"capacity":0,"accounted":0}), 10 * gib).unwrap());
}
