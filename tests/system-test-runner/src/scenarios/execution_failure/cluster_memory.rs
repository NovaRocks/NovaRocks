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

#[path = "pool_arbitration.rs"]
mod pool_arbitration;
#[path = "pool_drain.rs"]
mod pool_drain;
mod probe;
#[path = "process_memory.rs"]
mod process_memory;
pub(super) use probe::Probe;
use probe::{Layout, pause_reader};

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
            .with_workers(BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "Bind the original statements to Task admission and cluster memory observations",
            ))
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
            let narrow = self.pressure && index == 0;
            let layout = if index == 0 {
                self.probe.map(Probe::layout)
            } else if self.probe == Some(Probe::Drain) && index == 1 {
                Some(pool_drain::CORRECTION)
            } else {
                None
            }
            .unwrap_or(if narrow {
                Layout(160, 76, 68)
            } else {
                Layout(512, 64, 256)
            });
            if self.probe == Some(Probe::Drain) {
                overlay.set(target, RoleFile::Config, "exchange.max-buffer-size", "1MB");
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
        if self.probe == Some(Probe::Drain) {
            return self
                .intent
                .freeze_with_receivers(Probe::Drain.statements(), &self.receivers, size, deadline)
                .map(Some);
        }
        if let Some(probe) = self.probe {
            return Ok(Some(self.intent.freeze(
                probe.statements(),
                &[],
                size,
                deadline,
            )?));
        }
        let queries = if self.pressure {
            pressure::queries()
        } else {
            limits::queries()
        };
        let statements = queries.iter().map(|sql| observed_statement(sql)).collect();
        Ok(Some(self.intent.freeze(statements, &[], size, deadline)?))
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
            .map(|row| format!("({row},{MIB},{})", if row == 1 { 5 } else { 0 }))
            .collect::<Vec<_>>()
            .join(", ");
        for catalog in CATALOGS {
            session.execute(format!("CREATE SCHEMA {catalog}.ns"))?;
            session.execute(format!(
                "CREATE TABLE {catalog}.ns.input (row_no INTEGER, width BIGINT, delay_s BIGINT)"
            ))?;
            expect_update_count(
                &session.execute(format!("INSERT INTO {catalog}.ns.input VALUES {input}"))?,
                ROWS as u64,
            )?;
        }
        let baseline = resource_snapshot(context)?;

        let result = (|| {
            if self.pressure {
                check.exercise(
                    context,
                    vec![self.intent.take(0)?, self.intent.take(1)?],
                    Case::Pressure,
                )?;
            } else {
                for (i, case) in [Case::User, Case::Total, Case::Success]
                    .into_iter()
                    .enumerate()
                {
                    check.exercise(context, vec![self.intent.take(i)?], case)?;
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

pub(super) fn branch(node: usize, divisor: u64, delay: u64) -> String {
    format!(
        "SELECT sum(strpos(rpad('x', width / {divisor}, 'x'), IF(sleep(delay_s * {delay}), 'x', 'y'))) AS hits FROM {}.ns.input",
        CATALOGS[node]
    )
}

pub(super) fn distributed() -> String {
    let parts = [branch(0, 2, 1), branch(1, 1, 1), branch(2, 1, 1)];
    format!(
        "SELECT sum(hits) AS hits FROM ({}) branches",
        parts.join(" UNION ALL ")
    )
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
        Self::begin(context, selected, None)
    }
    fn begin(
        context: &mut ScenarioContext,
        selected: SelectedStatement,
        pause: Option<probe::ReadPause>,
    ) -> Result<Self> {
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
                .run_with_page_observer(deadline, pause_reader(pause, deadline), |t| {
                    trace = json!(t)
                })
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
            let expected_failure = index == 0 && case != Case::Success;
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
                        (131073,"EXCEEDED_GLOBAL_MEMORY_LIMIT",format!("Query exceeded distributed {reason} memory limit of {}MB",limits::LIMIT_MB))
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
                    result.is_result_set() && result.rows == [vec![TrinoValue::Integer(ROWS * 3)]],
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
    observations(&log, CLUSTER_MEMORY_ROUND)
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

    // Reconstruct both rankings from one observation. Missing data cannot
    // supply the strict inequalities required by these positive witnesses.
    fn witness(&self, sample: &Value, case: Case, ids: &[QueryId], manager: bool) -> Result<bool> {
        let nodes = sample["nodes"]
            .as_array()
            .context("missing memory observations")?;
        if nodes.len() != BACKENDS {
            return Ok(false);
        }
        let mut totals = vec![0_u128; ids.len()];
        let mut blocked = totals.clone();
        let mut max = totals.clone();
        for (index, process) in self.workers.iter().enumerate() {
            let Some(node) = nodes.iter().find(|n| n["process"] == process.to_string()) else {
                return Ok(false);
            };
            if node["usable"] != true {
                return Ok(false);
            }
            let full = report_full(node, self.pools[index])?;
            if full != (case == Case::Pressure && index == 0)
                || (manager && full && node["fresh"] != true)
            {
                return Ok(false);
            }
            for (i, id) in ids.iter().enumerate() {
                let amount = node["balances"]
                    .as_array()
                    .context("query balances")?
                    .iter()
                    .find(|b| b[0] == id.high() && b[1] == id.low())
                    .and_then(|b| b[2].as_i64())
                    .unwrap_or(0)
                    .max(0) as u128;
                if amount >= u128::from(self.node_limits[index]) {
                    return Ok(false);
                }
                if amount == 0 && !(case == Case::Pressure && i == 0 && index != 0) {
                    return Ok(false);
                }
                totals[i] += amount;
                max[i] = max[i].max(amount);
                if full {
                    blocked[i] += amount;
                }
            }
        }
        let limit = u128::from(limits::LIMIT_MB * MIB);
        let target = match case {
            Case::Pressure => blocked[0] > blocked[1] && blocked[1] > 0 && totals[0] < totals[1],
            Case::User | Case::Total | Case::Success => max[0] < limit && limit < totals[0],
        };
        if !target
            || totals
                .iter()
                .any(|&amount| amount >= u128::from(DEFAULT_USER))
        {
            return Ok(false);
        }
        if !manager {
            return Ok(true);
        }
        if sample["policy"] != "TotalReservationOnBlockedNodes" || sample["published"] != true {
            return Ok(false);
        }
        let limited = matches!(case, Case::User | Case::Total);
        if limited
            && (sample["pressure"]["coverage"] != "skipped"
                || sample["pressure"]["skip_reason"] != "limit_requested")
        {
            return Ok(false);
        }
        for stage in if limited {
            &["limit"][..]
        } else {
            &["limit", "pressure"][..]
        } {
            let traversal = &sample[*stage];
            if traversal["coverage"] != "complete" {
                return Ok(false);
            }
            let candidates = traversal["candidates"]
                .as_array()
                .context("round candidates missing")?;
            if candidates.len() != ids.len() {
                return Ok(false);
            }
            for (i, id) in ids.iter().enumerate() {
                let key = query_key(*id);
                let Some(candidate) = candidates.iter().find(|c| c["id"] == key) else {
                    return Ok(false);
                };
                let user = if case == Case::User {
                    limits::LIMIT_MB * MIB
                } else {
                    DEFAULT_USER
                };
                let total = if case == Case::Total {
                    limits::LIMIT_MB * MIB
                } else {
                    DEFAULT_TOTAL
                };
                ensure!(
                    candidate["trigger"] == (case == Case::Pressure && blocked[i] > 0)
                        && candidate["user_limit"] == user
                        && candidate["total_limit"] == total
                        && candidate["total"] == totals[i].to_string()
                        && candidate["blocked"] == blocked[i].to_string(),
                    "effective limits or rankings differ from original round"
                );
            }
        }
        Ok(true)
    }

    fn verify(
        &self,
        case: Case,
        ids: &[QueryId],
        samples: &[Value],
        rounds: &[Value],
    ) -> Result<()> {
        let mut independent = false;
        for sample in samples {
            independent |=
                sample["clients_in_flight"] == true && self.witness(sample, case, ids, false)?;
        }
        ensure!(
            independent,
            "independent Worker reads did not show {case:?} placement and balances"
        );
        let mut requested = 0;
        let mut confirmed = false;
        for round in rounds {
            let requests = round["requests"]
                .as_array()
                .context("round omitted submissions")?;
            if case == Case::Success && self.witness(round, case, ids, true)? {
                confirmed = true;
            }
            for request in requests {
                if !ids.iter().any(|q| request["id"] == query_key(*q)) {
                    continue;
                }
                requested += 1;
                let (decision, reason) = match case {
                    Case::User => ("limit", "user"),
                    Case::Total => ("limit", "total"),
                    Case::Pressure => ("pressure", "pressure"),
                    Case::Success => anyhow::bail!("control query selected for cancellation"),
                };
                ensure!(
                    request["id"] == query_key(ids[0])
                        && request["stage"] == decision
                        && round[decision]["candidates"]
                            .as_array()
                            .is_some_and(|entries| entries
                                .iter()
                                .any(|entry| entry["id"] == request["id"]
                                    && entry["generation"] == request["generation"]))
                        && request["reason"] == reason
                        && request["result"] == "requested"
                        && round["decision"] == decision,
                    "wrong or unsuccessful memory decision: {request}"
                );
                confirmed = self.witness(round, case, ids, true)?;
            }
        }
        ensure!(
            confirmed && requested == usize::from(case != Case::Success),
            "no unique matching decision version for {case:?}: {requested} submissions, {} rounds",
            rounds.len()
        );
        Ok(())
    }
}

impl Check {
    fn exercise(
        &self,
        context: &mut ScenarioContext,
        selected: Vec<SelectedStatement>,
        case: Case,
    ) -> Result<()> {
        let origin = Instant::now();
        let mut samples = Vec::new();
        let mut clients = Vec::new();
        let mut evidence = Vec::new();
        let mut ids = Vec::new();
        let mut result = (|| -> Result<()> {
            for statement in selected {
                clients.push(Client::start(context, statement)?);
                if case == Case::Pressure && clients.len() == 1 {
                    // Do not start the second query until A actually holds Q1.
                    loop {
                        ensure!(
                            !clients[0].reader.is_finished(),
                            "Q1 returned before holding pressure on A"
                        );
                        self.read(context, origin, &mut samples)?;
                        if let Some(binding) =
                            single_attempt::participant(context, &clients[0].selected, 0)?
                        {
                            let id = binding.execution()?.query_id();
                            if samples.last().unwrap()["nodes"][0]["balances"]
                                .as_array()
                                .context("query balances")?
                                .iter()
                                .any(|b| {
                                    b[0] == id.high()
                                        && b[1] == id.low()
                                        && b[2].as_i64().is_some_and(|n| n >= ROWS * MIB as i64)
                                })
                            {
                                break;
                            }
                        }
                        thread::sleep(
                            context
                                .remaining("wait for original reservation")?
                                .min(Duration::from_millis(25)),
                        );
                    }
                }
            }
            let start = samples.len();
            while clients.iter().all(|c| !c.reader.is_finished()) {
                self.read(context, origin, &mut samples)?;
                samples.last_mut().unwrap()["clients_in_flight"] =
                    json!(clients.iter().all(|c| !c.reader.is_finished()));
                thread::sleep(
                    context
                        .remaining("sample active cluster memory")?
                        .min(Duration::from_millis(40)),
                );
            }
            ensure!(samples.len() > start, "no overlapping client observations");
            Ok(())
        })();
        for (i, client) in clients.into_iter().enumerate() {
            let mut record = Value::Null;
            let finished = client.finish(context, case, i, &mut record, result.is_err());
            evidence.push(record);
            result = combine(result, finished.map(|id| ids.push(id)));
        }
        let mut decisions = Vec::new();
        result = combine(result, rounds(context).map(|seen| decisions = seen));
        if result.is_ok() {
            result = self.verify(case, &ids, &samples, &decisions);
        }
        let output = json!({"case":format!("{case:?}"),"clients":evidence,"independent_reads":samples,"coordinator_rounds":decisions,
            "failure":result.as_ref().err().map(|e|format!("{e:#}"))});
        combine(
            result,
            write_artifact(context, &format!("memory-{case:?}.json"), &output),
        )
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
