// SPDX-License-Identifier: Apache-2.0
//! One harness owns role directories, Task positions, independent Control
//! reads, original traces and cleanup. No action changes a server decision.

use super::*;
use crate::scenarios::sql_execution_controls::StatementSpec;
use novarocks_observation_markers::{
    CLUSTER_MEMORY_CONCLUSION, EXCHANGE_SEND_PRESSURE, EXCHANGE_SNAPSHOT, ObservationAction,
    ROOT_QUEUE_PROGRESS, WORKER_MEMORY_CYCLE,
};

mod positions;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scenarios::execution_failure) enum Probe {
    Drain,
    Arbitration { reverse: bool, physical: bool },
    Process { rise: bool },
}

#[derive(Clone, Copy)]
pub(super) struct Layout(pub u64, pub u64, pub u64);

impl Probe {
    pub(in crate::scenarios::execution_failure) fn scenario(self) -> ClusterMemory {
        ClusterMemory {
            probe: Some(self),
            ..ClusterMemory::new(false)
        }
    }
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Drain => "execution-failure/pool-drain",
            Self::Arbitration { .. } => "execution-failure/pool-arbitration",
            Self::Process { .. } => "execution-failure/process-memory",
        }
    }
    pub(super) fn declaration(self) -> ScenarioDeclaration {
        let mut declaration = match self {
            Self::Drain => pool_drain::declaration(),
            Self::Arbitration { .. } => pool_arbitration::declaration(),
            Self::Process { .. } => process_memory::declaration(),
        };
        declaration
            .owned_inputs
            .extend(ScenarioDeclaration::container(file!()).owned_inputs);
        declaration
            .owned_inputs
            .extend(ScenarioDeclaration::container(positions::INPUT).owned_inputs);
        declaration
    }
    pub(super) fn layout(self) -> Layout {
        match self {
            Self::Drain => pool_drain::LAYOUT,
            Self::Arbitration { physical: true, .. } => {
                budget::overlap_layout(process_memory::host_page())
            }
            Self::Arbitration { .. } => pool_arbitration::LAYOUT,
            Self::Process { .. } => process_memory::LAYOUT,
        }
    }
    pub(super) fn loads(self) -> Vec<Load> {
        match self {
            Self::Drain => {
                let mut loads = pool_drain::loads();
                let mut mixed = pool_drain::loads().remove(0);
                mixed.name = "drain-with-creates";
                loads.push(mixed);
                loads
            }
            Self::Arbitration { reverse, physical } => {
                let mut load = pool_arbitration::loads().remove(usize::from(reverse));
                if physical {
                    load.name = if reverse {
                        "overlap-reverse"
                    } else {
                        "overlap"
                    };
                }
                vec![load]
            }
            Self::Process { rise: true } => vec![process_memory::escalation()],
            Self::Process { rise: false } => process_memory::loads(),
        }
    }
    pub(super) fn statements(self) -> Vec<StatementSpec> {
        self.loads()
            .into_iter()
            .flat_map(|load| {
                let padding = load.statements() - load.queries.len();
                load.queries
                    .into_iter()
                    .chain((0..padding).map(|_| Query {
                        sql: "SELECT 484".into(),
                        expected: vec![484],
                        union_rows: false,
                    }))
                    .enumerate()
                    .map(move |(index, query)| (load.name, index, query))
            })
            .map(|(name, index, query)| {
                let mut spec = observed_statement(&query.sql);
                if self == Self::Drain && name != "correction" && index == 0 {
                    spec.faults.push((pool_drain::SOURCE, pool_drain::HOLD));
                    spec.observations.push((
                        pool_drain::SOURCE,
                        ObservationAction::ExchangeSnapshot.as_str(),
                        None,
                    ));
                }
                if !matches!(self, Self::Process { .. }) {
                    spec.observations
                        .push((0, ObservationAction::ExchangeSnapshot.as_str(), None));
                }
                if query.union_rows {
                    spec.observations.push((
                        0,
                        ObservationAction::RootAcknowledgement.as_str(),
                        None,
                    ));
                }
                spec
            })
            // One separately bound reference statement per trial. These
            // never participate in a probe grant or a Worker page action.
            .chain(
                self.loads()
                    .into_iter()
                    .map(|_| observed_statement("SELECT 484")),
            )
            .collect()
    }

    pub(super) fn run(
        self,
        check: &Check,
        intent: &SqlIntentOwner,
        receivers: &crate::scenarios::direct_execution_controls::DirectIntentOwner,
        context: &mut ScenarioContext,
        session: &mut SqlSession,
    ) -> Result<()> {
        let Layout(p, h, limit) = self.layout();
        let Layout(other, headroom, node_limit) = if self == Self::Drain {
            pool_drain::CORRECTION
        } else {
            Layout(512, 64, 256)
        };
        ensure!(
            check.pools
                == [
                    p * MIB * 9 / 10 - h * MIB,
                    other * MIB * 9 / 10 - headroom * MIB,
                    512 * MIB * 9 / 10 - 64 * MIB
                ]
                && check.node_limits == [limit * MIB, node_limit * MIB, 256 * MIB],
            "role layouts changed"
        );
        let mut tables = Vec::new();
        let mut schemas = Vec::new();
        let rows = if matches!(self, Self::Process { .. }) {
            ROWS
        } else {
            262144
        };
        let mut result = (|| {
            for catalog in CATALOGS {
                let schema = format!("{catalog}.ns");
                session.execute(format!("CREATE SCHEMA {schema}"))?;
                schemas.push(schema.clone());
                let table = format!("{schema}.input");
                session.execute(format!(
                    "CREATE TABLE {table} (row_no BIGINT, width BIGINT)"
                ))?;
                tables.push(table.clone());
                let sql = format!(
                    "INSERT INTO {table} SELECT sequential_number, {MIB} FROM TABLE(sequence(1,{rows}))"
                );
                expect_update_count(&session.execute(sql)?, rows as u64)?;
            }
            crate::scenarios::warm_memory(context, "memory_a.ns.input", "row_no", rows)?;
            let anchor_base = self.loads().iter().map(Load::statements).sum::<usize>();
            let mut offset = 0;
            for (trial, load) in self.loads().into_iter().enumerate() {
                let count = load.statements();
                place_next_singleton(
                    context,
                    session,
                    &check.workers,
                    usize::from(load.name == "correction"),
                    intent.take(anchor_base + trial)?,
                )?;
                let select = |i: usize| -> Result<SelectedStatement> { intent.take(offset + i) };
                let baseline = resource_snapshot(context)?;
                let observed = if load.name == "drain-with-creates" {
                    crate::scenarios::rpc_ingress::receive::with_creates(
                        context,
                        &receivers.get()?,
                        |context, drain| {
                            self.exercise(check, context, intent, trial, &load, select, Some(drain))
                        },
                    )
                } else {
                    self.exercise(check, context, intent, trial, &load, select, None)
                };
                // A failed window invalidates the remaining permissions.
                // Do not start another load against a withdrawn observer.
                combine(observed, await_resource_convergence(context, &baseline))?;
                offset += count;
                ensure!(
                    check.workers == processes(context)?,
                    "Worker process changed"
                );
                ensure!(
                    session.execute("SELECT 484")?.rows == [vec![TrinoValue::Integer(484)]],
                    "follow-up changed"
                );
            }
            Ok(())
        })();
        for table in tables.into_iter().rev() {
            result = combine(
                result,
                session
                    .execute(format!("DROP TABLE {table}"))
                    .map(|_| ())
                    .map_err(Into::into),
            );
        }
        for schema in schemas.into_iter().rev() {
            result = combine(
                result,
                session
                    .execute(format!("DROP SCHEMA {schema}"))
                    .map(|_| ())
                    .map_err(Into::into),
            );
        }
        combine(
            result,
            write_artifact(
                context,
                "fixture.json",
                &json!({"rows":rows,"width":MIB,"catalogs":CATALOGS,"workers":check.workers.iter().map(ToString::to_string).collect::<Vec<_>>(),"p":p*MIB*9/10,"h":h*MIB,"limit":limit*MIB,"c":0}),
            ),
        )
    }
}

/// Make the next statement run its singleton gathers on `workers[target]`.
///
/// Singleton gathers rotate by the original logical sequence over the sorted
/// live processes. Advance with real statements from the sequence the FE gave
/// `reference`, not from a count of startup, fixture or warmup statements.
/// Admission and placement are still verified from each trace.
pub(super) fn place_next_singleton(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    workers: &[WorkerProcessId],
    target: usize,
    reference: SelectedStatement,
) -> Result<()> {
    let mut order = workers.to_vec();
    order.sort();
    let index = order
        .iter()
        .position(|id| *id == workers[target])
        .context("Worker missing")?;
    let previous = positions::align(context, reference)?;
    let steps = rotation(previous, index, order.len())?;
    context.action(format!(
        "placement on Worker {target}: original sequence {previous}, target {index}, intervening statements {steps}"
    ));
    for _ in 0..steps {
        ensure!(
            session.execute("SELECT 484")?.rows == [vec![TrinoValue::Integer(484)]],
            "placement prelude failed"
        );
    }
    Ok(())
}

fn rotation(previous: u64, target: usize, width: usize) -> Result<usize> {
    ensure!(target < width, "missing placement target");
    let next = previous
        .checked_add(1)
        .context("logical sequence exhausted")?
        % width as u64;
    Ok((target + width - next as usize) % width)
}

pub(super) struct Load {
    pub name: &'static str,
    pub queries: Vec<Query>,
}
impl Load {
    // A complete rotation between consecutive originals keeps the
    // singleton on the same process. Include all intervening statements
    // in the original FE grant, but never in the Worker page action.
    pub(super) fn statements(&self) -> usize {
        1 + (self.queries.len() - 1) * BACKENDS
    }
}
pub(super) struct Query {
    pub sql: String,
    pub expected: Vec<i64>,
    pub union_rows: bool,
}
impl Query {
    pub fn groups(count: i64) -> Self {
        Self {
            sql: format!(
                "WITH SESSION novarocks_pipeline_dop = 1 SELECT count(*),sum(n) FROM (SELECT row_no, sum(1) n FROM memory_a.ns.input WHERE row_no <= {count} GROUP BY row_no) grouped_rows"
            ),
            expected: vec![count, count],
            union_rows: false,
        }
    }
}

pub(super) struct History {
    pub clients: Vec<Value>,
    pub samples: Vec<Value>,
    pub decisions: Vec<Value>,
    pub conclusions: Vec<Value>,
    pub cycles: Vec<Value>,
    pub events: Vec<Value>,
    pub timeline: Vec<Value>,
}

// Managed snapshots concatenate the two streams. Appending to stdout
// moves the stderr delimiter without removing any previous event.
pub(super) fn stream(log: &str, stdout: bool) -> Result<&str> {
    let (out, err) = log
        .split_once("\n[stderr]\n")
        .context("missing managed log streams")?;
    // A concurrent snapshot can end inside an event. Only a newline
    // authored by that same stream commits the record to the cursor.
    let bytes = if stdout { out } else { err };
    Ok(&bytes[..bytes.rfind('\n').map_or(0, |i| i + 1)])
}
pub(super) fn since<'a>(snapshot: &'a str, earlier: &str, stdout: bool) -> Result<&'a str> {
    let current = stream(snapshot, stdout)?;
    let prefix = stream(earlier, stdout)?;
    current
        .strip_prefix(prefix)
        .context("original role stream was truncated")
}

pub(super) fn lines(log: &str) -> Vec<Value> {
    records(
        log,
        &[
            novarocks_observation_markers::TASK_MEMORY_HOLD,
            EXCHANGE_SNAPSHOT,
            EXCHANGE_SEND_PRESSURE,
            ROOT_QUEUE_PROGRESS,
        ],
    )
}

pub(super) use crate::scenarios::observation_records::{num, records};

pub(super) fn pause_for(context: &ScenarioContext, duration: Duration) -> Result<()> {
    thread::sleep(
        context
            .remaining("observe original memory workload")?
            .min(duration),
    );
    Ok(())
}

impl Probe {
    fn exercise(
        self,
        check: &Check,
        context: &mut ScenarioContext,
        intent: &SqlIntentOwner,
        trial: usize,
        load: &Load,
        mut select: impl FnMut(usize) -> Result<SelectedStatement>,
        mut drain_streams: Option<crate::scenarios::rpc_ingress::receive::DrainStreams<'_>>,
    ) -> Result<()> {
        let mut h = History {
            clients: vec![],
            samples: vec![],
            decisions: vec![],
            conclusions: vec![],
            cycles: vec![],
            events: vec![],
            timeline: vec![],
        };
        let node = usize::from(load.name == "correction");
        let initial = context.handle().be_current_log_contents(node)?;
        let initial_fe = context.handle().fe_log_contents()?;
        let mut clients: Vec<Client> = Vec::new();
        let mut participants = Vec::new();
        let origin = Instant::now();
        let natural = load.name.starts_with("overlap") || load.name == "competition";
        let window = (!natural).then(|| intent.probe_window(trial)).transpose()?;
        let mut result = self.run_positions(
            positions::Round {
                check,
                intent,
                trial,
                load,
                window: window.as_ref(),
                initial: &initial,
                origin,
            },
            context,
            &mut select,
            &mut drain_streams,
            &mut h,
            &mut clients,
            &mut participants,
        );
        result = combine(result, control::finish(context, &mut participants));
        if result.is_err()
            && let Some(window) = window
        {
            result = combine(result, window.withdraw().map_err(Into::into));
        }
        if matches!(load.name, "drain" | "drain-with-creates")
            && let Some(client) = clients.first()
        {
            result = combine(
                result,
                pool_drain::release(context, &client.selected.token, true),
            );
        }
        if let Some(drain) = drain_streams {
            result = combine(result, drain(context));
        }
        let aborting = result.is_err();
        for (index, client) in clients.into_iter().enumerate() {
            let mut record = json!({"sql":client.selected.sql,"client":client.detail.query_id(),"token":client.selected.token});
            let finished = client.collect(context, &load.queries[index], aborting, &mut record);
            h.clients.push(record);
            result = combine(result, finished);
        }
        let gather = (|| {
            check.read(context, origin, &mut h.samples)?;
            let fe = context.handle().fe_log_contents()?;
            let log = since(&fe, &initial_fe, false)?;
            h.decisions = observations(log, CLUSTER_MEMORY_ROUND)?;
            h.conclusions = observations(log, CLUSTER_MEMORY_CONCLUSION)?;
            let be = context.handle().be_current_log_contents(node)?;
            let log = since(&be, &initial, true)?;
            h.cycles = observations(log, WORKER_MEMORY_CYCLE)?;
            h.events = lines(log);
            h.events.extend(lines(since(&be, &initial, false)?));
            Ok(())
        })();
        result = combine(result, gather);
        let mut coverage = None;
        if result.is_ok() {
            result = h
                .validate(
                    check,
                    if node == 0 {
                        self.layout()
                    } else {
                        pool_drain::CORRECTION
                    },
                    node,
                )
                .and_then(|()| match self {
                    Self::Drain if node == 1 => pool_drain::correction(&h),
                    Self::Drain => pool_drain::verify(&h),
                    Self::Arbitration { physical: true, .. } => {
                        pool_arbitration::verify_natural(&h, check, load.name)
                            .map(|hit| coverage = Some(hit))
                    }
                    Self::Arbitration {
                        physical: false, ..
                    } => pool_arbitration::verify(&h, check, load.name),
                    Self::Process { rise } => {
                        process_memory::verify(&h, load.name)?;
                        if rise {
                            coverage = Some(process_memory::rise(&h)?);
                        }
                        Ok(())
                    }
                });
        }
        let intervals =
            (matches!(self, Self::Process { .. })).then(|| process_memory::intervals(&h));
        let mut evidence = json!({"name":load.name,"physical_coverage":coverage.map(|hit| if hit {"covered"}else{"not-covered"}),"process_intervals":intervals,"clients":h.clients,"timeline":h.timeline,"independent_reads":h.samples,
            "coordinator_rounds":h.decisions,"conclusions":h.conclusions,"cycles":h.cycles,"events":h.events,
            "failure":result.as_ref().err().map(|e|format!("{e:#}"))});
        if self == Self::Drain && node == 0 {
            evidence["drain_budget"] = json!({
                "scope": "observed_window",
                "unit_bytes": UNIT_BYTES,
                "branch_bytes": budget::WINDOW / 3,
                "pool_bytes": check.pools[0],
                "recovery_capacity_exclusive": 6 * UNIT_BYTES,
            });
        }
        combine(
            result,
            write_artifact(context, &format!("memory-{}.json", load.name), &evidence),
        )
    }
}

impl Client {
    fn collect(
        self,
        context: &mut ScenarioContext,
        query: &Query,
        aborting: bool,
        record: &mut Value,
    ) -> Result<()> {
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
                .map_err(|_| anyhow::anyhow!("reader panic"))?;
            record["trace"] = trace;
            let stats = match &result {
                Ok(data) => {
                    record["rows"] = json!(data.rows.len());
                    record["pages"] = json!(data.pages);
                    if query.union_rows {
                        pool_drain::check_rows(data)?;
                    } else if query.sql.contains("SELECT row_no, rpad(CAST(row_no")
                        || query.sql.contains("rpad(chr(1)")
                    {
                        process_memory::check_rows(query, data)?;
                    } else {
                        let expected = query
                            .expected
                            .iter()
                            .copied()
                            .map(TrinoValue::Integer)
                            .collect::<Vec<_>>();
                        record["values"] =
                            json!(format!("{:?}", &data.rows[..data.rows.len().min(5)]));
                        ensure!(
                            data.is_result_set() && data.rows == [expected],
                            "wrong results {record}"
                        );
                    }
                    data.terminal_stats.as_ref()
                }
                Err(StatementFailure::Trino(error)) => {
                    record["error"] = json!(error);
                    let body = self
                        .detail
                        .get(StatementDetailView::Full, deadline)
                        .map_err(|e| anyhow::anyhow!("original infoUri: {e:?}"))?;
                    record["detail"] = serde_json::from_slice(&body)?;
                    let info = &record["detail"];
                    let code = json!({
                        "code":error.error_code,
                        "name":error.error_name,
                        "type":error.error_type
                    });
                    ensure!(
                        info["queryId"] == self.detail.query_id()
                            && info["errorCode"] == code
                            && info["failureInfo"]["message"] == error.message,
                        "terminal and detail disagree"
                    );
                    error.terminal_stats.as_deref()
                }
                Err(error) => anyhow::bail!("missing terminal page: {error:?}"),
            }
            .context("missing terminal statistics")?;
            ensure!(
                stats.query_id == self.detail.query_id(),
                "client identity changed"
            );
            record["terminal_stats"] = json!(stats.raw_stats);
            if aborting
                || result.is_err() && record["error"]["errorType"] != "INSUFFICIENT_RESOURCES"
            {
                anyhow::bail!("no resource terminal after submission: {}", record["error"]);
            }
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(
                    &self.observation,
                    result.is_ok(),
                    deadline,
                )?;
            record["terminal"] = terminal_json(&terminal);
            if result.is_ok() {
                assert_healthy_terminal(&terminal)?;
            }
            ensure!(
                terminal.attempt_id == 1 && terminal.worker_node_executions_converged,
                "unfinished original attempt"
            );
            for node in 0..if query.union_rows { BACKENDS } else { 1 } {
                let binding = single_attempt::participant(context, &self.selected, node)?
                    .context("missing original Task")?;
                single_attempt::check_binding(&binding, &terminal)?;
            }
            record["id"] = json!([terminal.process_namespace as i64, terminal.local_sequence]);
            Ok(())
        })();
        combine(
            combine(observed, cancel),
            context
                .handle()
                .drain_query_lifecycle_statement_binding(&self.observation, deadline),
        )
    }
}

// A growth serial belongs to one runtime. The live gate and the offline
// interval proof must both close exactly the original registration.
pub(super) fn ends_growth(park: &Value, event: &Value) -> bool {
    (event["event"] == "growth_allowed" || event["event"] == "growth_abandoned")
        && [
            "process",
            "query_high",
            "query_low",
            "attempt",
            "stage",
            "task",
            "operator",
            "growth_id",
        ]
        .iter()
        .all(|key| !park[*key].is_null() && park[*key] == event[*key])
}

impl History {
    pub fn id(&self, index: usize) -> &Value {
        &self.clients[index]["id"]
    }
    pub fn success(&self, index: usize) -> Result<()> {
        ensure!(
            self.clients[index]["error"].is_null(),
            "expected success: {}",
            self.clients[index]["error"]
        );
        Ok(())
    }
    pub fn failure(
        &self,
        index: usize,
        code: u64,
        name: &str,
        message: &str,
        reason: &str,
    ) -> Result<&Value> {
        let error = &self.clients[index]["error"];
        ensure!(
            error["errorCode"] == code
                && error["errorName"] == name
                && error["errorType"] == "INSUFFICIENT_RESOURCES"
                && error["message"] == message,
            "unexpected error: {error}"
        );
        let conclusion = self
            .conclusions
            .iter()
            .find(|row| row["id"] == *self.id(index) && row["conclusion"] == "Failed")
            .context("missing logical failure")?;
        ensure!(
            conclusion["failure"]["reason"] == reason,
            "unexpected logical cause {conclusion}"
        );
        Ok(conclusion)
    }
    pub fn balance(&self, sample: &Value, index: usize, node: usize) -> Result<i64> {
        let id = self.id(index);
        let balances = sample["nodes"][node]["balances"]
            .as_array()
            .context("missing balances")?;
        Ok(balances
            .iter()
            .find(|v| v[0] == id[0] && v[1] == id[1])
            .and_then(|v| v[2].as_i64())
            .unwrap_or(0))
    }
    pub fn window(&self, park: &Value) -> Result<(u64, u64, bool)> {
        ensure!(
            num(park, "step_growth")? > 0
                && park["task_restricted"] == "true"
                && num(park, "remaining_bytes")? > 0
                && num(park, "registration_q")? >= num(park, "registration_e")?
                && num(park, "attempt")? == 1
                && park["process"] == self.cycles[0]["process"],
            "growth not restricted {park}"
        );
        let end = self
            .events
            .iter()
            .find(|row| ends_growth(park, row))
            .context("no end for original growth")?;
        ensure!(
            park["remaining_bytes"] == end["remaining_bytes"],
            "registration changed"
        );
        let (start, finish) = (num(park, "at_ns")?, num(end, "at_ns")?);
        ensure!(finish > start, "nonpositive park interval");
        Ok((start, finish, end["event"] == "growth_allowed"))
    }
    fn validate(&self, check: &Check, Layout(bound, h, _): Layout, node: usize) -> Result<()> {
        let p = bound * MIB * 9 / 10;
        let b = p - h * MIB;
        ensure!(
            !self.samples.is_empty() && !self.cycles.is_empty(),
            "missing Control readings or Worker cycles"
        );
        for sample in &self.samples {
            for (i, worker) in check.workers.iter().enumerate() {
                let node = &sample["nodes"][i];
                ensure!(
                    node["process"] == worker.to_string()
                        && node["usable"] == true
                        && num(node, "capacity")? <= check.pools[i],
                    "independent report changed"
                );
            }
        }
        for index in 0..self.clients.len() {
            ensure!(
                self.samples
                    .iter()
                    .any(|s| self.balance(s, index, node).is_ok_and(|v| v > 0)),
                "missing original balance for client {index}"
            );
        }
        let mut previous = None;
        let mut ended = 0;
        for cycle in &self.cycles {
            ensure!(
                cycle["process"] == check.workers[node].to_string()
                    && cycle["p"] == p
                    && cycle["h"] == h * MIB
                    && cycle["b"] == b
                    && cycle["c"] == 0,
                "invalid Worker layout"
            );
            let at = num(cycle, "at_ns")?;
            ensure!(at >= ended, "overlapping cycles");
            ended = num(cycle, "end_ns")?;
            let initial = &cycle["before"];
            let sample = if u128::from(num(initial, "j")?) * 10 >= u128::from(p) * 9 {
                ensure!(
                    cycle["purge"] == "succeeded"
                        && num(&cycle["after"], "epoch")? > num(initial, "epoch")?,
                    "missing post-purge refresh"
                );
                &cycle["after"]
            } else {
                ensure!(
                    cycle["purge"] == "none" && cycle["after"].is_null(),
                    "unexpected purge"
                );
                initial
            };
            let physical = (i128::from(sample["q"].as_i64().context("signed Q")?)
                - i128::from(num(sample, "f")?))
            .max(0);
            let outside = (i128::from(num(sample, "a")?) - physical).max(0);
            let t = b.saturating_sub((outside - i128::from(h * MIB)).max(0) as u64);
            let prev = num(cycle, "previous")?;
            ensure!(
                sample["k"] == 0
                    && cycle["deduction"] == 0
                    && cycle["target"] == t
                    && previous.is_none_or(|v| v == prev)
                    && cycle["capacity"] == t.min(prev),
                "incorrect physical correction: {cycle}"
            );
            previous = Some(t);
        }
        Ok(())
    }
}

#[cfg(test)]
mod cursor_tests {
    use super::*;
    #[test]
    fn placement_uses_the_current_sequence_even_after_unrelated_statements() {
        for previous in [1, 4, 8, 13, 500, 1_000_000_000] {
            for width in 1..=4 {
                for target in 0..width {
                    let steps = rotation(previous, target, width).unwrap();
                    assert!(steps < width);
                    assert_eq!((previous as usize + steps + 1) % width, target);
                }
            }
        }
        assert!(rotation(1, 0, 0).is_err());
    }

    #[test]
    fn snapshots_commit_only_complete_records_in_each_stream() {
        let before = "[stdout]\nfirst\nseco\n[stderr]\nold\nrece";
        let after = "[stdout]\nfirst\nsecond\nthird\n[stderr]\nold\nreceipt\n";
        assert_eq!(since(after, before, true).unwrap(), "second\n");
        assert_eq!(since(after, before, false).unwrap(), "receipt\n");
        assert!(since(before, after, true).is_err());
    }
}
