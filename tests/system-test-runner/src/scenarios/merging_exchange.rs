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

//! Drive one original ordered input with the same signed Exchange fault
//! actor as the unordered scenarios. Never sort the client result here.
use super::*;
use novarocks_observation_markers::{
    EXCHANGE_MERGE, EXCHANGE_MERGE_CLAIM, EXCHANGE_SNAPSHOT, EXCHANGE_UNIT_OFFER,
};

use crate::scenarios::execution_failure::{EXCHANGE_BUDGET_INPUTS, exchange_memory_layout};
use crate::scenarios::sql_execution_controls::MemorySchedule;
use novarocks_dev_controls::memory::{MemoryPoint, Signal, TaskHold, TaskSignals};

const OFFSET: i64 = 8193;
const LIMIT: i64 = 808;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Run {
    MissingHead,
    Cancel,
    Replay,
    Drain,
    Pressure,
    QueryLimit,
    CancelHead,
    Sibling,
    ParentStop,
}

pub(crate) fn scenarios() -> Vec<Box<dyn Scenario>> {
    [
        Run::MissingHead,
        Run::Cancel,
        Run::Replay,
        Run::Drain,
        Run::Pressure,
        Run::QueryLimit,
        Run::CancelHead,
        Run::Sibling,
        Run::ParentStop,
    ]
    .into_iter()
    .map(|run| Box::new(ExchangeFlow::new(Case::Merge(run))) as Box<dyn Scenario>)
    .collect()
}

impl Run {
    pub(super) fn declaration(self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!());
        if self.memory_schedule().is_some() {
            for input in EXCHANGE_BUDGET_INPUTS {
                declaration
                    .owned_inputs
                    .extend(ScenarioDeclaration::container(input).owned_inputs);
            }
        }
        declaration
    }

    pub(super) fn queries(self) -> Vec<String> {
        let mut queries = vec![self.sql()];
        if self == Self::Pressure {
            queries.push(format!(
                "SELECT SUM(k) AS k FROM {} GROUP BY k",
                qualified_table(TABLE)
            ));
        }
        queries
    }

    pub(super) fn configure(self, config: &mut ScenarioLaunchConfig) {
        if self.memory_schedule().is_none() {
            return;
        }
        let (process, headroom, limit, _) = exchange_memory_layout();
        for (file, key, value) in [
            (
                RoleFile::Sidecar,
                "novarocks.runtime.mem-limit",
                format!("{process}M"),
            ),
            (
                RoleFile::Config,
                "memory.heap-headroom-per-node",
                format!("{headroom}MB"),
            ),
            (
                RoleFile::Config,
                "query.max-memory-per-node",
                format!("{limit}MB"),
            ),
        ] {
            config
                .config_overlay
                .set(RoleTarget::AllBe, file, key, value);
        }
    }

    pub(super) fn memory_schedule(self) -> Option<MemorySchedule> {
        let (_, _, _, unit) = exchange_memory_layout();
        // The cluster-memory fixture funds twelve units per Worker and
        // ten per query. Only the real receiver will advance this grant.
        let reservation = match self {
            Self::Pressure => 5 * unit,
            Self::QueryLimit => 10 * unit,
            Self::CancelHead => 0,
            _ => return None,
        };
        let mut memory = MemorySchedule::default();
        for node in 0..REQUIRED_BACKENDS {
            memory.tasks.insert(
                (0, node),
                TaskHold {
                    point: MemoryPoint::MergeHead,
                    reserve_bytes: reservation,
                },
            );
            if self == Self::Pressure {
                memory.tasks.insert(
                    (1, node),
                    TaskHold {
                        point: MemoryPoint::BeforeBlock,
                        reserve_bytes: 8 * unit,
                    },
                );
            }
        }
        Some(memory)
    }

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::MissingHead => "exchange/merging-missing-head",
            Self::Cancel => "exchange/merging-cancel",
            Self::Replay => "exchange/merging-unit-replay",
            Self::Drain => "exchange/merging-consumed",
            Self::Pressure => "exchange/merging-restricted-input",
            Self::QueryLimit => "exchange/merging-query-limit",
            Self::CancelHead => "exchange/merging-cancel-held-head",
            Self::Sibling => "exchange/merging-keeps-sibling",
            Self::ParentStop => "exchange/merging-parent-keeps-sibling",
        }
    }
    pub(super) fn features(self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "exchange.flow",
            secondary: match self {
                Self::Cancel | Self::CancelHead => &["exchange.lifecycle", "query.cancel"],
                Self::Pressure | Self::QueryLimit => &["exchange.lifecycle", "query.memory"],
                _ => &["exchange.lifecycle"],
            },
        }
    }
    pub(super) fn window(self) -> u64 {
        if self == Self::Replay {
            REPLAY_RECEIVE_WINDOW_BYTES
        } else {
            8192
        }
    }
    fn take(self) -> i64 {
        if self == Self::Drain { ROWS } else { LIMIT }
    }
    pub(super) fn sql(self) -> String {
        if matches!(self, Self::Sibling | Self::ParentStop) {
            let first = if self == Self::Sibling {
                format!("{} LIMIT 1", gather_sql())
            } else {
                format!(
                    "SELECT k FROM ({} LIMIT {}) x WHERE k > 0 LIMIT 1",
                    gather_sql(),
                    OFFSET + LIMIT
                )
            };
            return format!(
                "({first}) UNION ALL ({} DESC LIMIT {})",
                gather_sql(),
                ROWS - 1
            );
        }
        format!("{} OFFSET {OFFSET} LIMIT {}", gather_sql(), self.take())
    }
    pub(super) fn outcome(self) -> Outcome {
        if matches!(self, Self::Cancel | Self::CancelHead | Self::QueryLimit) {
            Outcome::Cancelled
        } else {
            Outcome::Ordered {
                skip: OFFSET,
                take: self.take(),
            }
        }
    }
    pub(super) fn receiver(self, context: &mut ScenarioContext) -> Result<ExplainedReceiver> {
        let plan = explain(context, &self.sql(), false)?;
        let nodes = plan_nodes(&plan.contract)?;
        let mut receivers = nodes
            .iter()
            .filter(|n| n.header.contains("MERGING-EXCHANGE"));
        let merge = receivers
            .next()
            .context("physical ordered gather missing")?;
        ensure!(receivers.next().is_none(), "ambiguous ordered receiver");
        let receiver = receiver_contract_on(&plan.contract, merge)?;
        ensure!(
            nodes.iter().any(|n| n.fragment == merge.fragment
                && n.depth + 1 == merge.depth
                && n.header.contains("LIMIT")
                && n.line < merge.line),
            "final ordered Limit missing"
        );
        retain(
            context,
            "ordered-receiver.json",
            &json!({"plan":plan,"receiver":receiver,"N":OFFSET+self.take()}),
        )?;
        Ok(receiver)
    }

    fn events(
        context: &mut ScenarioContext,
        candidate: &ExchangeFaultCandidate,
    ) -> Result<Vec<String>> {
        Self::node_events(
            context,
            candidate,
            candidate.target.stream().destination_node().get(),
        )
    }

    fn node_events(
        context: &mut ScenarioContext,
        candidate: &ExchangeFaultCandidate,
        node: i32,
    ) -> Result<Vec<String>> {
        let dest = candidate.target.stream().destination();
        let id = dest.query_execution_id();
        let execution = format!(
            "{}:{}:{}",
            id.query_id().high(),
            id.query_id().low(),
            id.attempt_id().get()
        );
        let key = dest.task_key().to_string();
        let mut events = vec![];
        for backend in 0..REQUIRED_BACKENDS {
            let log = context.handle().be_stdout_contents(backend, usize::MAX)?;
            for line in log.lines().filter(|line| line.contains(EXCHANGE_SNAPSHOT)) {
                if scalar::<String>(line, "execution_id").ok().as_ref() != Some(&execution)
                    || scalar::<String>(line, "destination_task_key").ok().as_ref() != Some(&key)
                    || scalar::<i32>(line, "node_id").ok() != Some(node)
                {
                    continue;
                }
                if matches!(
                    scalar::<String>(line, "event")?.as_str(),
                    EXCHANGE_UNIT_OFFER | EXCHANGE_MERGE | EXCHANGE_MERGE_CLAIM
                ) {
                    events.push(line.to_owned());
                }
            }
        }
        Ok(events)
    }
    /// The receiving Task counts each merged row once, whether it is then
    /// skipped or returned. A repeated delivery adds nothing. One BIGINT
    /// value has eight bytes.
    fn receiver_work(
        context: &mut ScenarioContext,
        candidate: &ExchangeFaultCandidate,
        evidence: &mut Value,
    ) -> Result<()> {
        let task = candidate.target.stream().destination();
        let id = task.query_execution_id();
        let identity = [
            format!(
                "execution_id={}:{}:{}",
                id.query_id().high(),
                id.query_id().low(),
                id.attempt_id().get()
            ),
            format!("stage={}", task.stage_id().get()),
            format!("task={}", task.task_id().get()),
            format!("backend={}", task.worker_process_id()),
        ];
        let expected = [
            ("processed_rows", OFFSET + LIMIT),
            ("processed_bytes", 8 * (OFFSET + LIMIT)),
            ("output_rows", LIMIT),
            ("output_bytes", 8 * LIMIT),
        ];
        loop {
            context.remaining("observe the final work of the receiving Task")?;
            let mut last = None;
            for backend in 0..REQUIRED_BACKENDS {
                let log = context.handle().be_stdout_contents(backend, usize::MAX)?;
                last = last.or_else(|| {
                    log.lines()
                        .filter(|line| {
                            let words = line.split_ascii_whitespace().collect::<Vec<_>>();
                            line.contains(novarocks_observation_markers::TASK_USAGE_SAMPLED)
                                && identity.iter().all(|key| words.contains(&key.as_str()))
                                && !words.contains(&"source=running")
                        })
                        .next_back()
                        .map(str::to_owned)
                });
            }
            let Some(line) = last else {
                std::thread::sleep(std::time::Duration::from_millis(20));
                continue;
            };
            phase(evidence, json!({"receiving_task": line}));
            for (key, value) in expected {
                ensure!(
                    line.split_ascii_whitespace()
                        .any(|word| word == format!("{key}=Some({value})")),
                    "the receiving Task reported another {key} than {value}: {line}"
                );
            }
            return Ok(());
        }
    }
    pub(super) fn account(
        self,
        context: &mut ScenarioContext,
        candidate: &ExchangeFaultCandidate,
        evidence: &mut Value,
    ) -> Result<()> {
        let events = Self::events(context, candidate)?;
        retain(context, "ordered-input-events.json", &events)?;
        let mut first = BTreeMap::<String, u64>::new();
        let mut large = std::collections::BTreeSet::new();
        let (mut replayed, mut merged, mut skipped, mut published, mut received) =
            (0u64, 0u64, 0u64, 0u64, 0u64);
        let mut close = None;
        let mut senders = None;
        let mut claims = BTreeMap::<String, u64>::new();
        for event in events {
            let rows = scalar::<u64>(&event, "rows")?;
            match scalar::<String>(&event, "event")?.as_str() {
                EXCHANGE_UNIT_OFFER => {
                    let task = scalar::<String>(&event, "source_task_key")?;
                    *first.entry(task.clone()).or_default() += rows;
                    replayed += scalar::<u64>(&event, "replay_units")?;
                    if scalar::<u64>(&event, "units")? == 1
                        && scalar::<u64>(&event, "wire_bytes")? > self.window()
                    {
                        large.insert(task);
                    }
                }
                EXCHANGE_MERGE_CLAIM => {
                    let stream = format!(
                        "{}:{}",
                        scalar::<String>(&event, "source_task_key")?,
                        scalar::<u32>(&event, "sender_ordinal")?
                    );
                    let next = claims.entry(stream).or_default();
                    *next += 1;
                    ensure!(
                        scalar::<u64>(&event, "sequence")? == *next,
                        "noncontiguous merge claim"
                    );
                    received += rows;
                }
                EXCHANGE_MERGE => match scalar::<String>(&event, "path")?.as_str() {
                    "open" => senders = Some(scalar::<usize>(&event, "sender_count")?),
                    "confirm" => {
                        merged += rows;
                        skipped += scalar::<u64>(&event, "skipped_rows")?;
                    }
                    "restricted" => {}
                    "publish" => published += rows,
                    stop => ensure!(
                        close.replace(stop.to_owned()).is_none(),
                        "input stopped twice"
                    ),
                },
                _ => unreachable!(),
            }
        }
        let cap = (OFFSET + self.take()) as u64;
        phase(
            evidence,
            json!({"first_offer_rows":first,"replayed_units":replayed,"oversized_senders":large,
            "claimed_units":claims,"received_rows":received,"merged_rows":merged,"skipped_rows":skipped,
            "published_rows":published,"close":close,"sender_count":senders}),
        );
        ensure!(
            senders.is_some_and(|count| count >= 2) && first.values().all(|r| *r <= cap),
            "missing roster or per-Task N exceeded"
        );
        if matches!(self, Self::Cancel | Self::CancelHead | Self::QueryLimit) {
            ensure!(
                published == 0 && merged == 0,
                "advanced without a required head"
            );
            return Ok(());
        }
        ensure!(
            first.len() >= 2
                && claims.len() >= 2
                && received >= merged
                && first.values().sum::<u64>() >= received,
            "insufficient original stream evidence"
        );
        ensure!(
            merged == cap.min(ROWS as u64)
                && skipped == OFFSET as u64
                && published == merged - skipped,
            "ordered window accounting disagrees"
        );
        if self == Self::Replay {
            ensure!(replayed > 0, "no physical replay on selected input");
            Self::receiver_work(context, candidate, evidence)?;
        } else {
            ensure!(
                large.len() >= 2,
                "two heads did not exceed the receive window"
            );
        }
        ensure!(
            close.as_deref()
                == Some(if self == Self::Drain {
                    "consumed"
                } else {
                    "withdrawn"
                }),
            "wrong ordered input exit"
        );
        Ok(())
    }
}

impl ExchangeFlow {
    pub(super) fn merge(
        &self,
        run: Run,
        context: &mut ScenarioContext,
        fault: &RootReplyFaultControl,
        jobs: &mut Vec<QueryJob>,
        evidence: &mut Value,
    ) -> Result<()> {
        if matches!(run, Run::Sibling | Run::ParentStop) {
            return self.merge_siblings(run, context, fault, jobs, evidence);
        }
        if run == Run::Replay {
            self.replay(context, fault, jobs, evidence)?;
            return short_query(context);
        }
        if run.memory_schedule().is_some() {
            return self.merge_memory(run, context, fault, jobs, evidence);
        }
        let receiver = run.receiver(context)?;
        capture(
            context,
            fault,
            ExchangeFaultAction::HoldDataBeforeForward,
            Some(receiver.node),
        )?;
        jobs.push(QueryJob::start(
            context,
            self.intent.take(0)?,
            settings(false, 120),
        )?);
        let job = &mut jobs[0];
        let candidate = bind_candidate(context, fault, job, &receiver)?;
        ensure!(
            candidate
                .message_range
                .is_some_and(|range| range.first.get() == 1),
            "held a successor instead of the required head"
        );
        let (park, window) = hold_parked(context, fault, &candidate, Duration::ZERO)?;
        let held = Run::events(context, &candidate)?;
        ensure!(
            job.is_in_flight()
                && held
                    .iter()
                    .all(|line| !line.contains("path=confirm") && !line.contains("path=publish")),
            "receiver advanced before original head"
        );
        if run == Run::Cancel {
            job.cancel()?;
        }
        fault.release_exchange();
        let outcome = job.finish(context, run.outcome())?;
        if run != Run::Cancel {
            require_wake(context, &candidate, &park)?;
        }
        let receipt = await_fault_exit(context, fault)?;
        let idle = await_flow_idle(context)?;
        phase(
            evidence,
            json!({"candidate":candidate,"park":park,"window":window,"while_held":held,"result":outcome,"fault":receipt,"idle":idle}),
        );
        run.account(context, &candidate, evidence)?;
        short_query(context)
    }
}

const HOLD: &str = novarocks_dev_controls::QueryLifecycleFaultKind::TaskMemoryHold.as_str();

fn wait_signal(
    context: &mut ScenarioContext,
    job: &QueryJob,
    backend: usize,
    signals: &TaskSignals,
    step: Signal,
) -> Result<()> {
    while !signals.received(step)? {
        context.remaining("await the selected Task memory action")?;
        ensure!(
            job.is_in_flight() && !signals.received(Signal::Released)?,
            "original statement ended before {step:?}"
        );
        thread::park_timeout(POLL);
    }
    ensure!(
        context
            .handle()
            .selected_query_lifecycle_fault_hit(backend, HOLD, &job.selected.token)?,
        "memory action did not hit the nominated statement on its Worker"
    );
    Ok(())
}

fn release_actions(context: &mut ScenarioContext, active: &mut Vec<String>) -> Result<()> {
    let mut cleanup = Ok(());
    while let Some(token) = active.pop() {
        for node in 0..REQUIRED_BACKENDS {
            cleanup = combine(
                cleanup,
                context
                    .handle()
                    .end_selected_query_lifecycle_fault(node, HOLD, &token),
            );
        }
    }
    cleanup
}

impl ExchangeFlow {
    fn merge_memory(
        &self,
        run: Run,
        context: &mut ScenarioContext,
        fault: &RootReplyFaultControl,
        jobs: &mut Vec<QueryJob>,
        evidence: &mut Value,
    ) -> Result<()> {
        let receiver = run.receiver(context)?;
        capture(
            context,
            fault,
            ExchangeFaultAction::HoldDataBeforeForward,
            Some(receiver.node),
        )?;
        jobs.push(QueryJob::start(
            context,
            self.intent.take(0)?,
            settings(false, 120),
        )?);
        let mut active = vec![jobs[0].selected.token.clone()];
        let primary = (|| -> Result<()> {
            let candidate = bind_candidate(context, fault, &jobs[0], &receiver)?;
            let dest = candidate.target.stream().destination();
            let node = candidate.backend_index;
            let signals = self.intent.task_signals(&jobs[0].selected, node)?;
            wait_signal(context, &jobs[0], node, &signals, Signal::Arrived)?;
            let before = Run::events(context, &candidate)?;
            ensure!(
                before
                    .iter()
                    .any(|line| line.contains(EXCHANGE_MERGE_CLAIM))
                    && before.iter().all(|line| !line.contains("path=confirm")),
                "missing original claimed head before merge comparison"
            );
            let (_, _, limit_mb, _) = exchange_memory_layout();
            let limit = limit_mb << 20;
            let expected = match run {
                Run::CancelHead => {
                    jobs[0].cancel()?;
                    Outcome::Cancelled
                }
                Run::QueryLimit => {
                    // Fill the remaining balance, then let the receiver grow
                    // its own key storage. Control failure is not a verdict.
                    signals.publish(Signal::Reserve)?;
                    wait_signal(context, &jobs[0], node, &signals, Signal::Reserved)?;
                    signals.publish(Signal::Advance)?;
                    while !signals.received(Signal::Released)? {
                        context.remaining("await original merge memory refusal")?;
                        thread::park_timeout(POLL);
                    }
                    Outcome::QueryMemoryLimitPerNode(
                        limit,
                        dest,
                        "ordered-input-memory-failure.json",
                    )
                }
                Run::Pressure => {
                    jobs.push(QueryJob::start(
                        context,
                        self.intent.take(1)?,
                        settings(false, 120),
                    )?);
                    active.push(jobs[1].selected.token.clone());
                    let other = self.intent.task_signals(&jobs[1].selected, node)?;
                    wait_signal(context, &jobs[1], node, &other, Signal::Arrived)?;
                    other.publish(Signal::Reserve)?;
                    wait_signal(context, &jobs[1], node, &other, Signal::Reserved)?;
                    signals.publish(Signal::Reserve)?;
                    wait_signal(context, &jobs[0], node, &signals, Signal::Reserved)?;
                    signals.publish(Signal::Advance)?;
                    let restricted = loop {
                        context.remaining("observe the original merge under pressure")?;
                        ensure!(
                            jobs.iter().all(QueryJob::is_in_flight)
                                && original_still_held(&fault.exchange_observation()),
                            "lost one of the held statements or its input"
                        );
                        let events = Run::events(context, &candidate)?;
                        if events.iter().any(|line| line.contains("path=restricted")) {
                            break events;
                        }
                        thread::park_timeout(POLL);
                    };
                    fault.release_exchange();
                    let delivered = await_fault_exit(context, fault)?;
                    let waiting = Run::events(context, &candidate)?;
                    let held_source = candidate
                        .target
                        .stream()
                        .source()
                        .task()
                        .task_key()
                        .to_string();
                    ensure!(
                        !waiting
                            .iter()
                            .any(|line| line.contains(EXCHANGE_MERGE_CLAIM)
                                && scalar::<String>(line, "source_task_key").ok().as_ref()
                                    == Some(&held_source)),
                        "restricted receiver claimed the newly delivered head"
                    );
                    phase(
                        evidence,
                        json!({"restricted":restricted,"while_restricted":waiting,"delivery":delivered}),
                    );
                    run.outcome()
                }
                _ => unreachable!(),
            };
            fault.release_exchange();
            release_actions(context, &mut active)?;
            let terminal = jobs[0].finish(context, expected)?;
            if run == Run::QueryLimit {
                let failure = &terminal["query_memory_limit_per_node"];
                ensure!(
                    failure["stage"] == dest.stage_id().get()
                        && failure["task"] == dest.task_id().get()
                        && failure["allocated_bytes"].is_number()
                        && failure["requested"]
                            .as_u64()
                            .is_some_and(|bytes| bytes > 0 && bytes < limit),
                    "per-node growth refusal was not the actual merge Task"
                );
            }
            if run == Run::Pressure {
                let peer = jobs[1].finish(context, Outcome::Rows)?;
                phase(evidence, json!({"recovered_peer":peer}));
            }
            let idle = await_flow_idle(context)?;
            phase(
                evidence,
                json!({"candidate":candidate,"held":before,"terminal":terminal,"idle":idle}),
            );
            run.account(context, &candidate, evidence)?;
            short_query(context)
        })();
        fault.release_exchange();
        combine(primary, release_actions(context, &mut active))
    }
}

impl ExchangeFlow {
    fn merge_siblings(
        &self,
        run: Run,
        context: &mut ScenarioContext,
        fault: &RootReplyFaultControl,
        jobs: &mut Vec<QueryJob>,
        evidence: &mut Value,
    ) -> Result<()> {
        let plan = explain(context, &run.sql(), false)?;
        let sources = plan_nodes(&plan.contract)?
            .into_iter()
            .filter(|n| n.header.contains("MERGING-EXCHANGE"))
            .collect::<Vec<_>>();
        let [a, b] = sources.as_slice() else {
            bail!("expected two independent ordered inputs")
        };
        let direction = |node: &PlanNode<'_>| -> Result<bool> {
            let keys = plan
                .contract
                .lines()
                .skip(node.line + 1)
                .take_while(|line| !line.contains("[fragment="))
                .find(|line| line.contains("merge-by="))
                .context("missing imported keys")?;
            ensure!(
                keys.contains(" ASC ") ^ keys.contains(" DESC "),
                "ambiguous sibling order"
            );
            Ok(keys.contains(" ASC "))
        };
        let (first, second) = match (direction(a)?, direction(b)?) {
            (true, false) => (a, b),
            (false, true) => (b, a),
            _ => bail!("the two inputs lost their independent orders"),
        };
        ensure!(
            first.fragment == second.fragment && first.node != second.node,
            "two ordered inputs must belong to one fragment"
        );
        let sibling = receiver_contract(&plan.contract, second.node)?;
        let early = receiver_contract(&plan.contract, first.node)?;
        retain(
            context,
            "ordered-siblings-plan.json",
            &json!({"early":early,"sibling":sibling,"plan":plan}),
        )?;
        capture(
            context,
            fault,
            ExchangeFaultAction::HoldDataBeforeForward,
            Some(sibling.node),
        )?;
        jobs.push(QueryJob::start(
            context,
            self.intent.take(0)?,
            settings(false, 120),
        )?);
        let job = &mut jobs[0];
        let candidate = bind_candidate(context, fault, job, &sibling)?;
        let close = if run == Run::Sibling {
            "withdrawn"
        } else {
            "parent_stop"
        };
        // Match the original destination Task key as well as the two node IDs.
        let early_exit = loop {
            context.remaining("observe retirement while the other ordered input remains live")?;
            capture_healthy(fault)?;
            ensure!(
                job.is_in_flight() && original_still_held(&fault.exchange_observation()),
                "sibling escaped the hold"
            );
            let events = Run::node_events(context, &candidate, early.node)?;
            if let Some(ended) = events
                .iter()
                .find(|line| scalar::<String>(line, "path").as_deref().ok() == Some(close))
            {
                let confirmed = events
                    .iter()
                    .filter(|line| line.contains("path=confirm"))
                    .try_fold(0u64, |n, line| {
                        scalar::<u64>(line, "rows").map(|rows| n + rows)
                    })?;
                if run == Run::ParentStop {
                    ensure!(
                        confirmed > 0 && confirmed < (OFFSET + LIMIT) as u64,
                        "inner demand was fully satisfied before the parent stopped"
                    );
                } else {
                    ensure!(
                        confirmed == 1,
                        "inner receiver did not finish at its first row"
                    );
                }
                break json!({"stop":ended,"confirmed":confirmed,"events":events});
            }
            thread::park_timeout(POLL);
        };
        let held = Run::events(context, &candidate)?;
        fault.release_exchange();
        let result = job.finish(context, Outcome::Rows)?;
        let receipt = await_fault_exit(context, fault)?;
        let idle = await_flow_idle(context)?;
        let remaining = Run::events(context, &candidate)?;
        let claims = |events: &[String]| {
            events
                .iter()
                .filter(|e| e.contains(EXCHANGE_MERGE_CLAIM))
                .count()
        };
        ensure!(
            claims(&remaining) > claims(&held),
            "sibling claimed no data after independent retirement"
        );
        phase(
            evidence,
            json!({"candidate":candidate,"early":early_exit,"held":held,"remaining":remaining,"result":result,"fault":receipt,"idle":idle}),
        );
        short_query(context)
    }
}
