// SPDX-License-Identifier: Apache-2.0
//! Advance only on facts from the original FE round, Task or Worker cycle.
use super::*;
use control::{Participant, await_fact};
use novarocks_dev_controls::memory::PageWindow;
use std::fs;

pub(super) const INPUT: &str = file!();

pub(super) fn align(context: &mut ScenarioContext, statement: SelectedStatement) -> Result<u64> {
    let deadline = context.deadline();
    let session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    let pending = session.submit(&statement.sql)?;
    let (pending, observation) = statement.arm_pending(context, pending, &statement.sql)?;
    let result = (|| {
        ensure!(
            pending.run(deadline)?.0.rows == [vec![TrinoValue::Integer(484)]],
            "placement prelude changed"
        );
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
        assert_healthy_terminal(&terminal)?;
        Ok(terminal.local_sequence)
    })();
    combine(
        result,
        context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline),
    )
}

fn cycles(context: &mut ScenarioContext, node: usize, initial: &str) -> Result<Vec<Value>> {
    let log = context.handle().be_current_log_contents(node)?;
    observations(since(&log, initial, true)?, WORKER_MEMORY_CYCLE)
}

fn recovered(cycles: &[Value], released: u64, correction: bool) -> Result<bool> {
    let [.., previous, current] = cycles else {
        return Ok(false);
    };
    if num(previous, "at_ns")? <= released {
        return Ok(false);
    }
    let target = num(current, "target")?;
    let capacity = num(current, "capacity")?;
    let sample = if current["after"].is_object() {
        &current["after"]
    } else {
        &current["before"]
    };
    let q = sample["q"]
        .as_i64()
        .context("missing original signed balance")?;
    Ok(current["previous"] == previous["target"]
        && capacity == target.min(num(previous, "target")?)
        && (!correction || current["capacity"] == current["b"])
        && capacity > 0
        && i128::from(q) < i128::from(capacity))
}

fn read_page_result(page: &PageWindow) -> Result<Option<Value>> {
    let result = page.directory.join("result.json");
    if !result.try_exists()? {
        return Ok(None);
    }
    let result: Value = serde_json::from_slice(&fs::read(result)?)?;
    ensure!(
        result["error"].is_null(),
        "Worker page action failed: {result}"
    );
    Ok(Some(result))
}

fn pages(
    context: &mut ScenarioContext,
    step: &str,
    page: &PageWindow,
    h: &mut History,
    initial: &str,
) -> Result<()> {
    let node = page.backend_index;
    let correction = page.plan == PagePlan::Correction;
    if correction {
        await_fact(context, "await original pool capacity", |context| {
            Ok(cycles(context, node, initial)?
                .last()
                .filter(|c| c["capacity"] == c["b"])
                .map(|_| ()))
        })?;
    }
    // Initial preflight predates cluster startup, fixture preparation and
    // the live Root buffers. Recheck the outstanding allocation in situ.
    if let Some(peer) = &context.memory_peer {
        peer.before_pages(step, page.budget_bytes, context.deadline())?;
    } else {
        let host = crate::runner::memory_trials::resources::pending_pages(page.budget_bytes, 1)?;
        h.timeline
            .push(json!({"event":"page_headroom","host":host}));
    }
    context.remaining("start physical page allocation")?;
    fs::create_dir(page.directory.join("start"))?;
    let result = (|| {
        if correction {
            await_fact(context, "await physical correction", |context| {
                ensure!(
                    read_page_result(page)?.is_none(),
                    "correction ended before capacity fell"
                );
                let path = page.directory.join("ready.json");
                if !path.try_exists()? {
                    return Ok(None);
                }
                let ready: Value = serde_json::from_slice(&fs::read(path)?)?;
                let start = num(&ready, "ready_ns")?;
                let samples = cycles(context, node, initial)?;
                let Some(last) = samples.last() else {
                    return Ok(None);
                };
                ensure!(last["purge"] == "none", "correction entered purge range");
                Ok(
                    (num(last, "at_ns")? > start && num(last, "target")? < num(last, "b")?)
                        .then_some(()),
                )
            })?;
            fs::create_dir(page.directory.join("release"))?;
        }
        let result = await_fact(context, "await Worker page withdrawal", |_| {
            read_page_result(page)
        })?;
        let end = num(&result, "released_ns")?;
        h.timeline.push(json!({"event":"pages","result":result}));
        await_fact(context, "await two valid post-release targets", |context| {
            let samples = cycles(context, node, initial)?;
            Ok(recovered(&samples, end, correction)?.then_some(()))
        })
    })();
    if result.is_err() && !page.directory.join("release").try_exists()? {
        return combine(
            result,
            fs::create_dir(page.directory.join("release")).map_err(Into::into),
        );
    }
    result
}

fn drain(
    context: &mut ScenarioContext,
    check: &Check,
    h: &mut History,
    initial: &str,
    clients: &[Client],
    held: &mut [Participant],
    stream: &Value,
) -> Result<()> {
    let process = check.workers[0];
    held[2].advance()?;
    let park = control::wait_park(context, &clients[2], initial, process)?;
    let id = query_key(control::id(context, &clients[2], 0)?);
    let before = control::fresh_events(context, initial)?.len();
    h.timeline
        .push(json!({"event":"resume","observed":before,"park":park}));
    pool_drain::release(context, &clients[0].selected.token, false)?;
    held[0].advance()?;
    await_fact(
        context,
        "await restricted credit, first receipt and Root ACK",
        |context| {
            let log = context.handle().be_current_log_contents(0)?;
            // Delimit only stdout with the earlier cursor. The original
            // Task's publication receipt is on the independent stderr stream.
            let mut events = control::growth_events(&log, initial)?;
            events.extend(lines(since(&log, initial, false)?));
            let process = process.to_string();
            ensure!(
                pool_drain::live_park(&events, &process, &id)? == Some(&park),
                "growth wait closed before restricted progress"
            );
            let after = events.get(before..).context("lost Worker events")?;
            Ok(
                pool_drain::progress(after, stream, &process, num(&park, "at_ns")?, u64::MAX)?
                    .then_some(()),
            )
        },
    )?;
    held[1].release(context)?;
    await_fact(context, "await actual holder withdrawal", |context| {
        if !held[1].signals.received(Signal::Released)? {
            return Ok(None);
        }
        let log = context.handle().be_current_log_contents(0)?;
        let events = lines(since(&log, initial, false)?);
        let original = |phase: &str| {
            events.iter().find(|row| {
                row["marker"] == novarocks_observation_markers::TASK_MEMORY_HOLD
                    && row["token"] == held[1].token
                    && row["phase"] == phase
            })
        };
        let Some(released) = original("released") else {
            return Ok(None);
        };
        let withdrawal = original("withdrawing").context("missing holder withdrawal")?;
        pool_drain::check_refund(withdrawal, released)?;
        Ok(Some(()))
    })?;
    control::wait_end(context, initial, &park, true)?;
    Ok(())
}

fn arbitration(
    context: &mut ScenarioContext,
    h: &mut History,
    initial: &str,
    held: &mut [Participant],
    ids: &[Value; 2],
) -> Result<()> {
    let (index, observed) = await_fact(context, "await original growth dispositions", |context| {
        let events = control::fresh_events(context, initial)?;
        Ok(pool_arbitration::survivor(&events, ids)?.map(|i| (i, events.len())))
    })?;
    await_fact(context, "await actual victim withdrawal", |_| {
        Ok(held[1 - index]
            .signals
            .received(Signal::Released)?
            .then_some(()))
    })?;
    h.timeline.push(
        json!({"event":"release","index":index,"observed":observed,"token":held[index].token}),
    );
    held[index].release(context)
}

pub(super) struct Round<'a> {
    pub check: &'a Check,
    pub intent: &'a SqlIntentOwner,
    pub trial: usize,
    pub load: &'a Load,
    pub window: Option<&'a novarocks_dev_controls::memory::ProbeWindow>,
    pub initial: &'a str,
    pub origin: Instant,
}

impl Probe {
    pub(super) fn run_positions(
        self,
        round: Round<'_>,
        context: &mut ScenarioContext,
        select: &mut impl FnMut(usize) -> Result<SelectedStatement>,
        drain_streams: &mut Option<crate::scenarios::rpc_ingress::receive::DrainStreams<'_>>,
        h: &mut History,
        clients: &mut Vec<Client>,
        held: &mut Vec<Participant>,
    ) -> Result<()> {
        let Round {
            check,
            intent,
            trial,
            load,
            initial,
            window,
            origin,
        } = round;
        let overlap = load.name.starts_with("overlap");
        let correction = load.name == "correction";
        let draining = self == Self::Drain && !correction;
        let node = usize::from(correction);
        let mut next = load.queries.len();
        let mut stream = None;
        let source = context
            .handle()
            .be_current_log_contents(pool_drain::SOURCE)?;
        if let Some(w) = window {
            control::step(context, w, trial, ProbeStep::Drain)?;
        }
        for index in 0..load.queries.len() {
            if index != 0 {
                for _ in 1..BACKENDS {
                    align(context, select(next)?)?;
                    next += 1;
                }
            }
            let selected = select(index)?;
            held.push(Participant::select(intent, &selected, index, node)?);
            clients.push(Client::start(context, selected)?);
            let client = &clients[index];
            held[index].wait(context, client, Signal::Arrived)?;
            if index == 0 && draining {
                let dispatch =
                    pool_drain::await_dispatch(context, client, check, &source, initial)?;
                h.timeline
                    .push(json!({"event":"dispatch","stream":dispatch}));
                stream = Some(dispatch);
                let rows =
                    await_fact(context, "observe original accepted Root input", |context| {
                        let log = context.handle().be_current_log_contents(node)?;
                        let records = lines(since(&log, initial, false)?);
                        Ok(records
                            .iter()
                            .filter(|row| {
                                row["token"] == held[0].token && row["phase"] == "arrived"
                            })
                            .find_map(|row| {
                                row["point"]
                                    .as_str()?
                                    .strip_prefix("AcceptedRoot(")?
                                    .strip_suffix(')')?
                                    .parse::<u64>()
                                    .ok()
                            }))
                    })?;
                h.timeline.push(json!({"event":"paused","rows":rows}));
            }
        }

        control::pair_active(context, load.name, held, clients)?;
        check.read(context, origin, &mut h.samples)?;
        if draining || matches!(self, Self::Arbitration { .. }) {
            ensure!(
                num(&h.samples.last().unwrap()["nodes"][0], "capacity")? > 6 * UNIT_BYTES,
                "insufficient recovery margin before reservation"
            );
            if !overlap {
                for p in held.iter() {
                    p.reserve(context, &clients[p.index])?;
                }
            }
            if matches!(self, Self::Arbitration { .. }) && !overlap {
                for p in held.iter() {
                    p.advance()?;
                }
                for client in clients.iter() {
                    control::wait_park(context, client, initial, check.workers[0])?;
                }
            }
            if !overlap {
                check.read(context, origin, &mut h.samples)?;
                ensure!(
                    clients.iter().all(|client| !client.reader.is_finished()),
                    "early client exit"
                );
                let sample = h.samples.last_mut().unwrap();
                sample["phase"] = json!("trigger");
                sample["clients_in_flight"] = json!(true);
                if draining {
                    let ids = [
                        control::id(context, &clients[0], 0)?,
                        control::id(context, &clients[1], 0)?,
                        control::id(context, &clients[2], 0)?,
                    ];
                    pool_drain::check_balances(&sample["nodes"][0], &ids)?;
                }
                ensure!(
                    report_full(&sample["nodes"][0], check.pools[0])?,
                    "pressure did not fill the original pool"
                );
            }
        }
        let originals = matches!(self, Self::Arbitration { .. })
            .then(|| -> Result<_> {
                Ok([
                    query_key(control::id(context, &clients[0], 0)?),
                    query_key(control::id(context, &clients[1], 0)?),
                ])
            })
            .transpose()?;
        if draining || originals.is_some() {
            control::fresh_events(context, initial)?;
        }
        if let Some(dispatch) = stream {
            drain(context, check, h, initial, clients, held, &dispatch)?;
            if let Some(close) = drain_streams.take() {
                close(context)?;
            }
        } else if matches!(self, Self::Arbitration { .. }) && !overlap {
            let events = control::fresh_events(context, initial)?;
            h.timeline
                .push(json!({"event":"trigger","observed":events.len()}));
            control::step(
                context,
                window.context("missing trigger grant")?,
                trial,
                ProbeStep::Trigger,
            )?;
        } else {
            let page = intent.page_window(if correction { 0 } else { trial })?;
            pages(context, load.name, &page, h, initial)?;
        }
        if let Some(ids) = originals {
            arbitration(context, h, initial, held, &ids)?;
        }
        control::finish(context, held)?;
        if let Some(w) = window {
            control::step(context, w, trial, ProbeStep::Resume)?;
        }
        Ok(())
    }
}
