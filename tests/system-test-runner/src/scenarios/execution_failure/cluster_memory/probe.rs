// SPDX-License-Identifier: Apache-2.0
//! One harness owns role directories, client pauses, independent Control
//! reads, original traces and cleanup. No action changes a server decision.

use super::*;
use crate::scenarios::sql_execution_controls::StatementSpec;
use novarocks_observation_markers::{
    CLUSTER_MEMORY_CONCLUSION, EXCHANGE_SEND_PRESSURE, EXCHANGE_SNAPSHOT, ObservationAction,
    ROOT_QUEUE_PROGRESS, WORKER_MEMORY_CYCLE,
};
use std::sync::mpsc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::scenarios::execution_failure) enum Probe {
    Drain,
    Arbitration,
    Process,
}

#[derive(Clone, Copy)]
pub(super) struct Layout(pub u64, pub u64, pub u64);

pub(super) struct ReadPause {
    held: mpsc::Sender<(usize, usize)>,
    resume: mpsc::Receiver<()>,
}
pub(super) fn pause_reader(
    mut pause: Option<ReadPause>,
    deadline: Instant,
) -> impl FnMut(usize, usize) {
    move |pages, rows| {
        if rows > 0
            && let Some(p) = pause.take()
            && p.held.send((pages, rows)).is_ok()
        {
            let _ = p
                .resume
                .recv_timeout(deadline.saturating_duration_since(Instant::now()));
        }
    }
}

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
            Self::Arbitration => "execution-failure/pool-arbitration",
            Self::Process => "execution-failure/process-memory",
        }
    }
    pub(super) fn declaration(self) -> ScenarioDeclaration {
        let mut declaration = match self {
            Self::Drain => pool_drain::declaration(),
            Self::Arbitration => pool_arbitration::declaration(),
            Self::Process => process_memory::declaration(),
        };
        declaration
            .owned_inputs
            .extend(ScenarioDeclaration::container(file!()).owned_inputs);
        declaration
    }
    pub(super) fn layout(self) -> Layout {
        match self {
            Self::Drain => pool_drain::LAYOUT,
            Self::Arbitration => pool_arbitration::LAYOUT,
            Self::Process => process_memory::LAYOUT,
        }
    }
    fn loads(self) -> Vec<Load> {
        match self {
            Self::Drain => {
                let mut loads = pool_drain::loads();
                let mut mixed = pool_drain::loads().remove(0);
                mixed.name = "drain-with-creates";
                loads.push(mixed);
                loads
            }
            Self::Arbitration => pool_arbitration::loads(),
            Self::Process => process_memory::loads(),
        }
    }
    pub(super) fn statements(self) -> Vec<StatementSpec> {
        self.loads()
            .into_iter()
            .flat_map(|load| {
                load.queries
                    .into_iter()
                    .enumerate()
                    .map(move |(index, query)| (load.name, index, query))
            })
            .map(|(name, index, query)| {
                let mut spec = observed_statement(&query.sql);
                if self == Self::Arbitration && index == 0 {
                    spec.faults.push((0, pool_arbitration::HOLD));
                }
                if self == Self::Drain && name != "correction" && index == 0 {
                    spec.faults.push((pool_drain::SOURCE, pool_drain::HOLD));
                    spec.observations.push((
                        pool_drain::SOURCE,
                        ObservationAction::ExchangeSnapshot.as_str(),
                        None,
                    ));
                }
                if self != Self::Process {
                    spec.observations
                        .push((0, ObservationAction::ExchangeSnapshot.as_str(), None));
                }
                if query.pause {
                    spec.observations.push((
                        0,
                        ObservationAction::RootAcknowledgement.as_str(),
                        None,
                    ));
                }
                spec
            })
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
        let rows = if self == Self::Process { ROWS } else { 262144 };
        let mut result = (|| {
            for catalog in CATALOGS {
                let schema = format!("{catalog}.ns");
                session.execute(format!("CREATE SCHEMA {schema}"))?;
                schemas.push(schema.clone());
                let table = format!("{schema}.input");
                session.execute(format!(
                    "CREATE TABLE {table} (row_no BIGINT, width BIGINT, delay_s BIGINT)"
                ))?;
                tables.push(table.clone());
                let sql = format!(
                    "INSERT INTO {table} SELECT sequential_number, {MIB}, IF(sequential_number=1,1,0) FROM TABLE(sequence(1,{rows}))"
                );
                expect_update_count(&session.execute(sql)?, rows as u64)?;
            }
            if self == Self::Process {
                let table = "memory_a.ns.sort_keys";
                session.execute(format!("CREATE TABLE {table} (k BIGINT)"))?;
                tables.push(table.into());
                let n = process_memory::SORT_ROWS;
                for start in (1..=n).step_by(262144) {
                    let end = (start + 262143).min(n);
                    let insert = format!(
                        "INSERT INTO {table} SELECT sequential_number FROM TABLE(sequence({start},{end}))"
                    );
                    expect_update_count(&session.execute(insert)?, end - start + 1)?;
                }
            }
            // Singleton gathers rotate by the original logical sequence
            // over the sorted live processes. Advance with real statements;
            // admission and placement are still verified from each trace.
            let mut order = check.workers.clone();
            order.sort();
            let target = |index: usize| {
                order
                    .iter()
                    .position(|id| *id == check.workers[index])
                    .context("Worker missing")
            };
            let mut sequence = if self == Self::Process {
                4 + process_memory::SORT_ROWS.div_ceil(262144) as usize
            } else {
                4
            };
            let mut offset = 0;
            let mut all = Ok(());
            for load in self.loads() {
                // Put the gather for each grouped build on the constrained
                // worker. In the drain case advance before the short holder
                // so its lifetime still spans two consecutive fresh rounds.
                let select = |i: usize| -> Result<SelectedStatement> {
                    let placement = match (self, i) {
                        (Self::Arbitration, _) => Some((0, 0)),
                        (Self::Drain, 0) => Some((usize::from(load.name == "correction"), 0)),
                        (Self::Drain, 1) => Some((0, 1)),
                        (Self::Process, 0) if offset != 0 => Some((0, 0)),
                        _ => None,
                    };
                    if let Some((node, ahead)) = placement {
                        let index = target(node)?;
                        while (sequence + ahead) % order.len() != index {
                            ensure!(
                                session.execute("SELECT 484")?.rows
                                    == [vec![TrinoValue::Integer(484)]],
                                "placement prelude failed"
                            );
                            sequence += 1;
                        }
                    }
                    sequence += 1;
                    intent.take(offset + i)
                };
                let baseline = resource_snapshot(context)?;
                let count = load.queries.len();
                let observed = if load.name == "drain-with-creates" {
                    crate::scenarios::rpc_ingress::receive::with_creates(
                        context,
                        &receivers.get()?,
                        |context, drain| self.exercise(check, context, &load, select, Some(drain)),
                    )
                } else {
                    self.exercise(check, context, &load, select, None)
                };
                all = combine(all, observed);
                let convergence = await_resource_convergence(context, &baseline);
                if convergence.is_err() {
                    return combine(all, convergence);
                }
                offset += count;
                sequence += 1;
                ensure!(
                    check.workers == processes(context)?,
                    "Worker process changed"
                );
                ensure!(
                    session.execute("SELECT 484")?.rows == [vec![TrinoValue::Integer(484)]],
                    "follow-up changed"
                );
            }
            all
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
                &json!({"rows":rows,"width":MIB,"delay_at":1,"catalogs":CATALOGS,"workers":check.workers.iter().map(ToString::to_string).collect::<Vec<_>>(),"p":p*MIB*9/10,"h":h*MIB,"limit":limit*MIB,"c":0}),
            ),
        )
    }
}

pub(super) struct Load {
    pub name: &'static str,
    pub queries: Vec<Query>,
}
pub(super) struct Query {
    pub sql: String,
    pub expected: Vec<i64>,
    pub pause: bool,
    pub offset_ms: u64,
}
impl Query {
    pub fn holder(width_kib: u64, seconds: u64, offset_ms: u64, fill: &str) -> Self {
        Self {
            sql: format!(
                "WITH SESSION novarocks_pipeline_dop = 1 SELECT sum(strpos(rpad('x',width * {width_kib} / 1024,'{fill}'),IF(sleep(delay_s * {seconds}),'x','y'))) FROM memory_a.ns.input WHERE row_no <= {ROWS}"
            ),
            expected: vec![ROWS],
            pause: false,
            offset_ms,
        }
    }
    pub fn groups(count: i64, seconds: u64, offset_ms: u64) -> Self {
        Self {
            sql: format!(
                "WITH SESSION novarocks_pipeline_dop = 1 SELECT count(*), sum(n) FROM (SELECT row_no, sum(IF(sleep(delay_s * {seconds}),1,0)) AS n FROM memory_a.ns.input WHERE row_no<={count} GROUP BY row_no) grouped_rows"
            ),
            expected: vec![count, count],
            pause: false,
            offset_ms,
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
fn stream(log: &str, stdout: bool) -> Result<&str> {
    let (out, err) = log
        .split_once("\n[stderr]\n")
        .context("missing managed log streams")?;
    Ok(if stdout { out } else { err })
}
pub(super) fn since<'a>(snapshot: &'a str, earlier: &str, stdout: bool) -> Result<&'a str> {
    let current = stream(snapshot, stdout)?;
    let prefix = stream(earlier, stdout)?;
    current
        .strip_prefix(prefix)
        .context("original role stream was truncated")
}

fn lines(log: &str) -> Vec<Value> {
    records(
        log,
        &[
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
        let mut paused = None;
        let mut held_token = None;
        let mut held_split = None;
        let mut correction = None;
        let source = (matches!(load.name, "drain" | "drain-with-creates"))
            .then(|| context.handle().be_current_log_contents(pool_drain::SOURCE))
            .transpose()?;
        let origin = Instant::now();
        let mut launch_clock = origin;
        let mut result = (|| {
            if node == 1 {
                // Save an idle interval before the receive buffers are filled.
                for _ in 0..3 {
                    check.read(context, origin, &mut h.samples)?;
                    pause_for(context, Duration::from_millis(110))?;
                }
            }
            for (i, query) in load.queries.iter().enumerate() {
                let pause = if query.pause {
                    let (held, wait) = mpsc::channel();
                    let (release, resume) = mpsc::channel();
                    paused = Some((wait, release));
                    Some(ReadPause { held, resume })
                } else {
                    None
                };
                // The narrower batch can fill faster. Observe the first
                // holder's payload on A before launching its competitor.
                // Verify the identity against the original terminal below.
                if load.name == "normal" && i == 1 {
                    loop {
                        ensure!(
                            !clients[0].reader.is_finished(),
                            "first holder exited before the competing launch"
                        );
                        check.read(context, origin, &mut h.samples)?;
                        if h.samples.last().is_some_and(|sample| {
                            sample["nodes"][0]["balances"]
                                .as_array()
                                .is_some_and(|rows| {
                                    rows.iter().any(|row| {
                                        row[2]
                                            .as_i64()
                                            .is_some_and(|q| q >= process_memory::NORMAL_PAYLOAD)
                                    })
                                })
                        }) {
                            break;
                        }
                        pause_for(context, Duration::from_millis(25))?;
                    }
                }
                if load.name == "rising" && i == 2 {
                    loop {
                        // The sort client may receive the first failure before
                        // the Worker cycle is visible in the captured log.
                        // Only the competing holder must still be running.
                        ensure!(
                            !clients[1].reader.is_finished(),
                            "competing holder exited before the additional allocation"
                        );
                        let be = context.handle().be_current_log_contents(0)?;
                        let cycles =
                            observations(since(&be, &initial, true)?, WORKER_MEMORY_CYCLE)?;
                        if let Some(elapsed) = process_memory::growth_window(&cycles)? {
                            h.timeline.push(json!({
                                "event": "rising_pressure",
                                "since_first_ns": elapsed,
                                "us": origin.elapsed().as_micros()
                            }));
                            break;
                        }
                        check.read(context, origin, &mut h.samples)?;
                        pause_for(context, Duration::from_millis(15))?;
                    }
                }
                // Advancing singleton placement takes real time. Hold the
                // first scan while doing that work, then let both original
                // builds compete without intervening in their allocations.
                if self == Self::Arbitration && i == 1 {
                    let token = &clients[0].selected.token;
                    while context.handle().selected_split_hold(0, token)?.is_none() {
                        ensure!(
                            !clients[0].reader.is_finished(),
                            "first aggregation exited before its competitor"
                        );
                        pause_for(context, Duration::from_millis(query.offset_ms))?;
                    }
                    held_split = Some(token.clone());
                    h.timeline
                        .push(json!({"event":"split_held","us":origin.elapsed().as_micros()}));
                }
                let selected = select(i)?;
                // Start a short holder and then growth on consecutive fresh
                // coordinator rounds. Both original clients must still be live.
                if matches!(load.name, "drain" | "drain-with-creates") && i > 0 {
                    let earlier = context.handle().fe_log_contents()?;
                    loop {
                        ensure!(
                            !clients[i - 1].reader.is_finished(),
                            "holder released before scheduling growth"
                        );
                        let current = context.handle().fe_log_contents()?;
                        if let Some(round) =
                            observations(since(&current, &earlier, false)?, CLUSTER_MEMORY_ROUND)?
                                .last()
                            && let Some(view) = round["nodes"].as_array().and_then(|nodes| {
                                nodes
                                    .iter()
                                    .find(|n| n["process"] == check.workers[0].to_string())
                            })
                            && view["fresh"] == true
                            && view["usable"] == true
                            && !report_full(view, check.pools[0])?
                        {
                            h.timeline.push(json!({"event":"spare","version":round["version"],"us":origin.elapsed().as_micros()}));
                            break;
                        }
                        check.read(context, origin, &mut h.samples)?;
                        pause_for(context, Duration::from_millis(15))?;
                    }
                }
                let target = Duration::from_millis(query.offset_ms);
                while launch_clock.elapsed() < target {
                    check.read(context, origin, &mut h.samples)?;
                    pause_for(
                        context,
                        target
                            .saturating_sub(launch_clock.elapsed())
                            .min(Duration::from_millis(25)),
                    )?;
                }
                h.timeline
                    .push(json!({"event":"submit","client":i,"us":origin.elapsed().as_micros()}));
                if source.is_some() && i == 0 {
                    held_token = Some(selected.token.clone());
                }
                clients.push(Client::begin(context, selected, pause)?);
                if let Some(token) = &held_split {
                    context.handle().end_selected_query_lifecycle_fault(
                        0,
                        pool_arbitration::HOLD,
                        token,
                    )?;
                    held_split = None;
                    h.timeline
                        .push(json!({"event":"split_released","us":origin.elapsed().as_micros()}));
                }
                if let Some(source) = source.as_deref()
                    && i == 0
                {
                    let dispatch =
                        pool_drain::await_dispatch(context, &clients[0], check, source, &initial)?;
                    h.timeline.push(json!({"event":"dispatch","stream":dispatch,"us":origin.elapsed().as_micros()}));
                }
                if query.pause {
                    let (pages, rows) = paused
                        .as_ref()
                        .unwrap()
                        .0
                        .recv_timeout(context.remaining("wait for first data page")?)?;
                    if node == 1 {
                        correction =
                            Some(pool_drain::correction_load(context, check.workers[node])?);
                    }
                    launch_clock = Instant::now();
                    h.timeline.push(json!({"event":"paused","pages":pages,"rows":rows,"us":origin.elapsed().as_micros()}));
                }
            }
            while clients.iter().any(|c| !c.reader.is_finished()) {
                if paused.is_some() && node == 1 {
                    if launch_clock.elapsed() >= Duration::from_secs(2) {
                        h.timeline
                            .push(json!({"event":"resume","us":origin.elapsed().as_micros()}));
                        let (mut connection, prefix) =
                            correction.take().context("missing correction load")?;
                        prefix.cancel();
                        connection.close()?;
                        paused.take().unwrap().1.send(())?;
                    }
                } else if paused.is_some() {
                    ensure!(
                        clients.iter().all(|c| !c.reader.is_finished()),
                        "drain client exited before release"
                    );
                    let log = context.handle().be_current_log_contents(0)?;
                    let fresh = since(&log, &initial, true)?;
                    if fresh.contains("event=growth_park ")
                        && let Some(binding) =
                            context.handle().selected_execution_observation_binding(
                                0,
                                ObservationAction::ExchangeSnapshot.as_str(),
                                &clients[2].selected.token,
                                None,
                            )?
                    {
                        ensure!(
                            binding.attempt_id == 1
                                && binding.worker_process_id == check.workers[0].to_string(),
                            "unexpected aggregate binding"
                        );
                        let events = lines(fresh);
                        let id = json!([binding.query_id_hi, binding.query_id_lo]);
                        if let Some(park) =
                            pool_drain::live_park(&events, &binding.worker_process_id, &id)?
                        {
                            h.timeline.push(json!({"event":"resume","us":origin.elapsed().as_micros(),"observed":events.len(),"park":park}));
                            pool_drain::release(
                                context,
                                held_token.as_deref().context("missing sender")?,
                                false,
                            )?;
                            held_token = None;
                            paused.take().unwrap().1.send(())?;
                        }
                    }
                }
                // The third reader cannot finish successfully until its growth
                // wait ends. Keep the original Apply deadlines independent of
                // the remaining pages on the first reader.
                if let Some(drain) =
                    drain_streams.take_if(|_| paused.is_none() && clients[2].reader.is_finished())
                {
                    drain(context)?;
                    h.timeline
                        .push(json!({"event":"drained_streams","us":origin.elapsed().as_micros()}));
                }
                // Check the original registration before making the three
                // independent network calls. Release immediately on a hit.
                check.read(context, origin, &mut h.samples)?;
                pause_for(context, Duration::from_millis(25))?;
            }
            if let Some(drain) = drain_streams {
                drain(context)?;
                h.timeline
                    .push(json!({"event":"drained_streams","us":origin.elapsed().as_micros()}));
            }
            check.read(context, origin, &mut h.samples)?;
            Ok(())
        })();
        if let Some((mut connection, prefix)) = correction {
            prefix.cancel();
            result = combine(result, connection.close());
        }
        if let Some(token) = held_split {
            result = combine(
                result,
                context.handle().end_selected_query_lifecycle_fault(
                    0,
                    pool_arbitration::HOLD,
                    &token,
                ),
            );
        }
        if let Some(token) = held_token {
            result = combine(result, pool_drain::release(context, &token, true));
        }
        drop(paused);
        let aborting = result.is_err();
        for (index, client) in clients.into_iter().enumerate() {
            let mut record = json!({"sql":client.selected.sql,"client":client.detail.query_id()});
            let finished = client.collect(context, &load.queries[index], aborting, &mut record);
            h.clients.push(record);
            result = combine(result, finished);
        }
        let gather = (|| {
            for _ in 0..3 {
                pause_for(context, Duration::from_millis(110))?;
                check.read(context, origin, &mut h.samples)?;
            }
            let fe = context.handle().fe_log_contents()?;
            let log = since(&fe, &initial_fe, false)?;
            h.decisions = observations(log, CLUSTER_MEMORY_ROUND)?;
            h.conclusions = observations(log, CLUSTER_MEMORY_CONCLUSION)?;
            let be = context.handle().be_current_log_contents(node)?;
            let log = since(&be, &initial, true)?;
            h.cycles = observations(log, WORKER_MEMORY_CYCLE)?;
            h.events = lines(log);
            Ok(())
        })();
        result = combine(result, gather);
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
                    Self::Arbitration => pool_arbitration::verify(&h, check),
                    Self::Process => process_memory::verify(&h, load.name),
                });
        }
        let intervals = (self == Self::Process).then(|| process_memory::intervals(&h));
        let evidence = json!({"name":load.name,"process_intervals":intervals,"clients":h.clients,"timeline":h.timeline,"independent_reads":h.samples,
            "coordinator_rounds":h.decisions,"conclusions":h.conclusions,"cycles":h.cycles,"events":h.events,
            "failure":result.as_ref().err().map(|e|format!("{e:#}"))});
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
                    if query.pause {
                        pool_drain::check_rows(data)?;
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
            for node in 0..if query.pause { BACKENDS } else { 1 } {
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
    pub fn windows(&self, index: usize) -> Result<Vec<(u64, u64, bool)>> {
        let id = self.id(index);
        let high = id[0]
            .as_i64()
            .context("missing query namespace")?
            .to_string();
        let low = id[1]
            .as_u64()
            .context("missing query sequence")?
            .to_string();
        let mut windows = Vec::new();
        for park in self.events.iter().filter(|row| {
            row["event"] == "growth_park"
                && row["query_high"] == high
                && row["query_low"] == low
                && row["parks"] == "1"
        }) {
            windows.push(self.window(park)?);
        }
        Ok(windows)
    }

    pub fn window(&self, park: &Value) -> Result<(u64, u64, bool)> {
        ensure!(
            num(park, "remaining_bytes")? > 0
                && num(park, "registration_q")? >= num(park, "registration_e")?
                && num(park, "attempt")? == 1
                && park["process"] == self.cycles[0]["process"],
            "growth not restricted {park}"
        );
        let end = self
            .events
            .iter()
            .find(|row| {
                row["growth_id"] == park["growth_id"]
                    && (row["event"] == "growth_allowed" || row["event"] == "growth_abandoned")
            })
            .context("no end for original growth")?;
        for key in [
            "process",
            "stage",
            "task",
            "operator",
            "remaining_bytes",
            "query_high",
            "query_low",
        ] {
            ensure!(
                !park[key].is_null() && park[key] == end[key],
                "registration changed"
            );
        }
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
