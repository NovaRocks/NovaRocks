// SPDX-License-Identifier: Apache-2.0
//! Progress conditions for the original statements, with one original deadline.
use super::*;
use novarocks_dev_controls::memory::{ProbeStep, ProbeWindow, Signal, TaskSignals};

pub(super) struct Participant {
    pub index: usize,
    pub node: usize,
    pub token: String,
    pub signals: TaskSignals,
    ended: bool,
}

pub(super) const HOLD: &str =
    novarocks_dev_controls::QueryLifecycleFaultKind::TaskMemoryHold.as_str();

pub(super) fn await_fact<T>(
    context: &mut ScenarioContext,
    description: &str,
    mut read: impl FnMut(&mut ScenarioContext) -> Result<Option<T>>,
) -> Result<T> {
    loop {
        if let Some(fact) = read(context)? {
            return Ok(fact);
        }
        thread::sleep(
            context
                .remaining(description)?
                .min(Duration::from_millis(20)),
        );
    }
}

pub(super) fn step(
    context: &mut ScenarioContext,
    window: &ProbeWindow,
    index: usize,
    step: ProbeStep,
) -> Result<Vec<Value>> {
    window.request(step)?;
    let expected = match step {
        ProbeStep::Drain => "drain",
        ProbeStep::Prepare => "prepare",
        ProbeStep::Trigger => "trigger",
        ProbeStep::Resume => "resume",
    };
    await_fact(context, "await original FE memory round", |context| {
        if !window.completed(step)? {
            return Ok(None);
        }
        let history = rounds(context)?;
        let confirmed = history
            .iter()
            .any(|round| round["probe"]["window"] == index && round["probe"]["ack"] == expected);
        Ok(confirmed.then_some(history))
    })
}

impl Participant {
    pub(super) fn select(
        intent: &SqlIntentOwner,
        statement: &SelectedStatement,
        index: usize,
        node: usize,
    ) -> Result<Self> {
        Ok(Self {
            index,
            node,
            token: statement.token.clone(),
            signals: intent.task_signals(statement, node)?,
            ended: false,
        })
    }

    pub(super) fn wait(
        &self,
        context: &mut ScenarioContext,
        client: &Client,
        signal: Signal,
    ) -> Result<()> {
        await_fact(context, "await original Task position", |context| {
            ensure!(
                !client.reader.is_finished() && !self.signals.received(Signal::Released)?,
                "statement {} on Worker {} exited before {:?}",
                self.index,
                self.node,
                signal
            );
            if !self.signals.received(signal)? {
                return Ok(None);
            }
            ensure!(
                context.handle().selected_query_lifecycle_fault_hit(
                    self.node,
                    HOLD,
                    &self.token
                )?,
                "missing original Task action hit"
            );
            Ok(Some(()))
        })
    }

    pub(super) fn reserve(&self, context: &mut ScenarioContext, client: &Client) -> Result<()> {
        self.signals.publish(Signal::Reserve)?;
        self.wait(context, client, Signal::Reserved)
    }

    pub(super) fn advance(&self) -> Result<()> {
        Ok(self.signals.publish(Signal::Advance)?)
    }

    pub(super) fn release(&mut self, context: &mut ScenarioContext) -> Result<()> {
        if !self.ended {
            context
                .handle()
                .end_selected_query_lifecycle_fault(self.node, HOLD, &self.token)?;
            self.ended = true;
        }
        Ok(())
    }
}

pub(super) fn finish(
    context: &mut ScenarioContext,
    participants: &mut [Participant],
) -> Result<()> {
    let mut result = Ok(());
    for participant in participants {
        result = combine(result, participant.release(context));
    }
    result
}

pub(super) fn id(context: &mut ScenarioContext, client: &Client, node: usize) -> Result<QueryId> {
    let binding = single_attempt::participant(context, &client.selected, node)?
        .context("missing original execution binding")?;
    ensure!(binding.attempt_id == 1, "unexpected attempt");
    Ok(binding.execution()?.query_id())
}

fn recovery_margin(cycles: &[Value]) -> Result<()> {
    for cycle in cycles {
        ensure!(
            probe::num(cycle, "capacity")? > 6 * UNIT_BYTES,
            "effective pool can no longer cover the remaining reservations and work: {cycle}"
        );
    }
    Ok(())
}

pub(super) fn growth_events(log: &str, initial: &str) -> Result<Vec<Value>> {
    let current = probe::since(log, initial, true)?;
    let cycles = observations(current, novarocks_observation_markers::WORKER_MEMORY_CYCLE)?;
    recovery_margin(&cycles)?;
    Ok(probe::lines(current))
}

pub(super) fn fresh_events(context: &mut ScenarioContext, initial: &str) -> Result<Vec<Value>> {
    let log = context.handle().be_current_log_contents(0)?;
    growth_events(&log, initial)
}

pub(super) fn wait_park(
    context: &mut ScenarioContext,
    client: &Client,
    initial: &str,
    process: WorkerProcessId,
) -> Result<Value> {
    let query = query_key(id(context, client, 0)?);
    await_fact(context, "await real aggregate growth park", |context| {
        ensure!(
            !client.reader.is_finished(),
            "aggregate terminated before its memory wait"
        );
        let events = fresh_events(context, initial)?;
        Ok(pool_drain::live_park(&events, &process.to_string(), &query)?.cloned())
    })
}

pub(super) fn wait_end(
    context: &mut ScenarioContext,
    initial: &str,
    park: &Value,
    allowed: bool,
) -> Result<Vec<Value>> {
    await_fact(context, "await original growth disposition", |context| {
        let events = fresh_events(context, initial)?;
        let Some(end) = events.iter().find(|event| {
            event["growth_id"] == park["growth_id"]
                && (event["event"] == "growth_allowed" || event["event"] == "growth_abandoned")
        }) else {
            return Ok(None);
        };
        ensure!(
            (end["event"] == "growth_allowed") == allowed,
            "unexpected growth disposition {end}"
        );
        Ok(Some(events))
    })
}

pub(super) fn cluster_plan(pressure: bool) -> MemorySchedule {
    let mut schedule = MemorySchedule::default();
    let mut add = |key, point, n: u64| {
        schedule.tasks.insert(
            key,
            TaskHold {
                point,
                reserve_bytes: n * UNIT_BYTES,
            },
        );
    };
    if pressure {
        schedule.probes.push((ProbePlan::PrepareAndTrigger, 0..2));
        add((0, 0), MemoryPoint::BeforeBlock, 8);
        add((1, 0), MemoryPoint::BeforeBlock, 5);
        for node in 1..BACKENDS {
            add((1, node), MemoryPoint::Input, 6);
        }
    } else {
        for index in 0..3 {
            schedule.probes.push((ProbePlan::Trigger, index..index + 1));
            for node in 0..BACKENDS {
                add((index, node), MemoryPoint::Input, 6);
            }
        }
    }
    schedule
}

pub(super) fn probe_plan(loads: &[probe::Load]) -> Result<MemorySchedule> {
    use MemoryPoint::*;
    let mut schedule = MemorySchedule::default();
    let mut start: usize = 0;
    for load in loads {
        let end = start + load.queries.len();
        let next = start + load.statements();
        let mut add = |index: usize, node, point, multiple: u64| {
            schedule.tasks.insert(
                (start + index, node),
                TaskHold {
                    point,
                    reserve_bytes: multiple * UNIT_BYTES,
                },
            );
        };
        match load.name {
            "drain" | "drain-with-creates" => {
                schedule.probes.push((ProbePlan::Pause, start..next));
                add(0, 0, AcceptedRoot, 2);
                add(1, 0, Input, 8);
                add(2, 0, BeforeBlock, 3);
            }
            "arbitration" | "arbitration-reverse" | "overlap" | "overlap-reverse" => {
                let high = if load.name.ends_with("-reverse") {
                    1
                } else {
                    0
                };
                for index in 0..2 {
                    add(index, 0, BeforeBlock, if index == high { 8 } else { 5 });
                }
                if load.name.starts_with("overlap") {
                    let p = budget::overlap_layout().0 * MIB * 9 / 10;
                    schedule.pages.push((
                        process_memory::page_window(
                            PagePlan::Overlap,
                            0,
                            p,
                            p * 9 / 10 / 4096 * 4096,
                            UNIT_BYTES,
                        )?,
                        start..end,
                    ));
                } else {
                    schedule.probes.push((ProbePlan::Trigger, start..next));
                }
            }
            "correction" => {
                schedule.probes.push((ProbePlan::Pause, start..next));
                add(0, 1, AcceptedRoot, 0);
                let Layout(limit, headroom, _) = pool_drain::CORRECTION;
                schedule.pages.push((
                    process_memory::page_window(
                        PagePlan::Correction,
                        1,
                        limit * MIB * 9 / 10,
                        headroom * MIB + UNIT_BYTES,
                        UNIT_BYTES,
                    )?,
                    start..end,
                ));
            }
            name => {
                let mode = match name {
                    "normal" => PagePlan::Normal,
                    "slow" => PagePlan::SlowExit,
                    "competition" => PagePlan::Competition,
                    "rising" => PagePlan::Escalation,
                    _ => anyhow::bail!("unknown memory workload {name}"),
                };
                if mode != PagePlan::Competition {
                    schedule.probes.push((ProbePlan::Pause, start..next));
                }
                for index in 0..load.queries.len() {
                    add(index, 0, AcceptedRoot, 0);
                }
                let p = process_memory::LAYOUT.0 * MIB * 9 / 10;
                schedule.pages.push((
                    process_memory::page_window(mode, 0, p, p, (3 * ROWS as u64 + 1) * MIB)?,
                    start..end,
                ));
            }
        }
        start = next;
    }
    Ok(schedule)
}

pub(super) const INPUT: &str = file!();

pub(super) fn pair_active(
    context: &mut ScenarioContext,
    label: &str,
    held: &[Participant],
    clients: &[Client],
) -> Result<()> {
    let Some(peer) = context.memory_peer.clone() else {
        return Ok(());
    };
    let deadline = context.deadline();
    let node = held.first().context("no held Task")?.node;
    let read_cycle = |context: &mut ScenarioContext| -> Result<Option<u64>> {
        let log = context.handle().be_current_log_contents(node)?;
        let reports = observations(
            probe::stream(&log, true)?,
            novarocks_observation_markers::WORKER_MEMORY_CYCLE,
        )?;
        reports.last().map(|c| probe::num(c, "cycle")).transpose()
    };
    let initial = read_cycle(context)?;
    peer.overlap(label, deadline, || {
        for p in held {
            p.wait(context, &clients[p.index], Signal::Arrived)?;
        }
        Ok(())
    })?;
    await_fact(
        context,
        "await original sampler while Tasks remain active",
        |context| Ok((read_cycle(context)? > initial).then_some(())),
    )?;
    for p in held {
        p.wait(context, &clients[p.index], Signal::Arrived)?;
    }
    Ok(())
}

impl Check {
    pub(super) fn exercise(
        &self,
        context: &mut ScenarioContext,
        intent: &SqlIntentOwner,
        window_index: usize,
        selected: Vec<SelectedStatement>,
        case: Case,
    ) -> Result<()> {
        let window = intent.probe_window(window_index)?;
        let origin = Instant::now();
        let mut samples = vec![];
        let mut decisions = vec![];
        let mut clients = vec![];
        let mut ids = vec![];
        let mut held = vec![];
        let mut parks = vec![];
        let mut victim = None;
        let initial = context.handle().be_current_log_contents(0)?;
        let mut result = (|| -> Result<()> {
            step(context, &window, window_index, ProbeStep::Drain)?;
            for (index, statement) in selected.into_iter().enumerate() {
                clients.push(Client::start(context, statement)?);
                let client = &clients[index];
                for &(node, kind) in &client.selected.faults {
                    if kind != HOLD {
                        continue;
                    }
                    held.push(Participant::select(intent, &client.selected, index, node)?);
                    held.last()
                        .unwrap()
                        .wait(context, client, Signal::Arrived)?;
                }
                ids.push(id(context, client, 0)?);
            }
            if case != Case::Pressure {
                pair_active(context, &format!("{case:?}"), &held, &clients)?;
            }
            for participant in held.iter().filter(|p| p.node != 0) {
                participant.reserve(context, &clients[participant.index])?;
            }
            let sample = |context: &mut ScenarioContext,
                          samples: &mut Vec<Value>,
                          phase: &str|
             -> Result<()> {
                self.read(context, origin, samples)?;
                ensure!(
                    clients.iter().all(|c| !c.reader.is_finished()),
                    "client ended before probe permit"
                );
                let record = samples.last_mut().unwrap();
                record["phase"] = json!(phase);
                record["clients_in_flight"] = json!(true);
                Ok(())
            };
            if case == Case::Pressure {
                sample(context, &mut samples, "prepare")?;
                ensure!(
                    probe::num(
                        &samples.last().context("missing preflight sample")?["nodes"][0],
                        "capacity"
                    )? > 6 * UNIT_BYTES,
                    "insufficient Worker A recovery margin before filling the pool"
                );
                decisions = step(context, &window, window_index, ProbeStep::Prepare)?;
                self.prepared(&ids, &samples, &decisions)?;
                pair_active(context, "pressure", &held, &clients)?;
            }
            for participant in held.iter().filter(|p| p.node == 0) {
                participant.reserve(context, &clients[participant.index])?;
            }
            if case == Case::Pressure {
                for participant in held.iter().filter(|p| p.node == 0) {
                    participant.advance()?;
                }
                for client in &clients {
                    parks.push(wait_park(context, client, &initial, self.workers[0])?);
                }
            }
            sample(context, &mut samples, "trigger")?;
            decisions = step(context, &window, window_index, ProbeStep::Trigger)?;
            victim = self.verify(case, &ids, &samples, &decisions)?;
            if let Some(index) = victim {
                await_fact(context, "await original FE request on Worker", |context| {
                    if case == Case::Pressure {
                        fresh_events(context, &initial)?;
                    }
                    for p in held.iter().filter(|p| p.index == index) {
                        if !p.signals.received(Signal::Released)? {
                            return Ok(None);
                        }
                    }
                    Ok(Some(()))
                })?;
                for (i, park) in parks.iter().enumerate() {
                    wait_end(context, &initial, park, i != index)?;
                }
            }
            finish(context, &mut held)?;
            step(context, &window, window_index, ProbeStep::Resume)?;
            Ok(())
        })();
        result = combine(result, finish(context, &mut held));
        if result.is_err() {
            result = combine(result, window.withdraw().map_err(Into::into));
        }
        let mut evidence = vec![];
        for (i, client) in clients.into_iter().enumerate() {
            let mut record = Value::Null;
            let finished = client
                .finish(
                    context,
                    case,
                    i,
                    victim == Some(i),
                    &mut record,
                    result.is_err(),
                )
                .and_then(|id| {
                    ensure!(ids.get(i) == Some(&id), "client changed logical query");
                    Ok(())
                });
            evidence.push(record);
            result = combine(result, finished);
        }
        let conclusions = observations(
            probe::stream(&context.handle().fe_log_contents()?, false)?,
            novarocks_observation_markers::CLUSTER_MEMORY_CONCLUSION,
        )?;
        if result.is_ok() {
            result = ranking::conclusions(&ids, &decisions, &conclusions);
        }
        let output = json!({"case":format!("{case:?}"),"clients":evidence,"independent_reads":samples,"coordinator_rounds":decisions,"parks":parks,"conclusions":conclusions,
            "failure":result.as_ref().err().map(|e|format!("{e:#}"))});
        combine(
            result,
            write_artifact(context, &format!("memory-{case:?}.json"), &output),
        )
    }
}

#[cfg(test)]
mod margin_tests {
    use super::*;
    #[test]
    fn a_later_recovery_cannot_hide_one_bad_cycle() {
        let good = json!({"capacity":6*UNIT_BYTES+1});
        let bad = json!({"capacity":6*UNIT_BYTES});
        recovery_margin(std::slice::from_ref(&good)).unwrap();
        assert!(recovery_margin(&[good.clone(), bad, good]).is_err());
    }
}
