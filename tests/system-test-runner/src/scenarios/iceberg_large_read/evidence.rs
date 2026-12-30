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

//! Correlate the selected FE attempt with each original role and scan node.
//! Do not infer queue progress from SQL completion or S3 range counts.
use super::{
    Context, MIB, READER, Result, ScenarioContext, TARGET, Value, WORKERS, ensure, json, write,
};
use crate::scenarios::sql_execution_controls::SelectedStatement;
use markers::{
    ICEBERG_EQUALITY_INDEX as INDEX, TASK_PREPARED_DOP as DOP,
    TASK_SPLIT_ASSIGNMENT_ACCEPTED as ACCEPTED, TASK_SPLIT_QUEUE_CLOSE as CLOSE,
    TASK_SPLIT_QUEUE_DEQUEUE as DEQUEUE, TASK_SPLIT_QUEUE_OFFER as OFFER,
    TASK_SPLIT_WINDOW_ADOPT as ADOPT, TASK_SPLIT_WINDOW_PAUSE as PAUSE,
    TASK_SPLIT_WINDOW_RESUME as RESUME, TASK_SPLIT_WINDOW_SEND as SEND,
    TASK_SPLIT_WINDOW_WIRE as WIRE,
};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_dev_controls::target_binding::{StatementExecutionBinding, StatementSplitBinding};
use novarocks_observation_markers as markers;
use std::collections::{BTreeMap, BTreeSet};

fn field<'a>(line: &'a str, name: &str) -> Result<&'a str> {
    line.split_ascii_whitespace()
        .find_map(|part| {
            part.split_once('=')
                .filter(|(key, _)| *key == name)
                .map(|(_, v)| v)
        })
        .with_context(|| format!("missing {name} in {line}"))
}
fn num(line: &str, name: &str) -> Result<u64> {
    Ok(field(line, name)?.parse()?)
}
fn watermark(line: &str, name: &str) -> Result<Option<u64>> {
    let value = field(line, name)?;
    if value == "None" {
        return Ok(None);
    }
    Ok(Some(
        value
            .strip_prefix("Some(")
            .and_then(|v| v.strip_suffix(')'))
            .context("invalid queue watermark")?
            .parse()?,
    ))
}
fn execution(binding: &StatementExecutionBinding) -> String {
    format!(
        "{}:{}:{}",
        binding.query_id_hi, binding.query_id_lo, binding.attempt_id
    )
}
fn frontend(context: &mut ScenarioContext, selected: &SelectedStatement) -> Result<Vec<String>> {
    Ok(context
        .handle()
        .fe_log_contents()?
        .lines()
        .filter(|l| {
            [ADOPT, PAUSE, RESUME, SEND, WIRE]
                .iter()
                .any(|m| l.contains(*m))
                && field(l, "token").ok() == Some(selected.token.as_str())
        })
        .map(str::to_owned)
        .collect())
}
fn same_queue(a: &str, b: &str) -> bool {
    [
        "execution_id",
        "backend",
        "stage",
        "task",
        "attempt",
        "plan_node",
    ]
    .iter()
    .all(|k| field(a, k).is_ok_and(|v| field(b, k).ok() == Some(v)))
}
fn matches_target(line: &str, target: &StatementSplitBinding) -> bool {
    field(line, "backend").ok() == Some(target.statement.worker_process_id.as_str())
        && field(line, "execution_id").ok() == Some(execution(&target.statement).as_str())
        && num(line, "stage").ok() == Some(target.stage_id.into())
        && num(line, "task").ok() == Some(target.task_id.into())
        && num(line, "plan_node").ok() == Some(target.plan_node_id as u64)
}
fn validate_accounting(line: &str) -> Result<()> {
    for (used, queued, uncovered) in [
        ("used_bytes", "queued_bytes", "uncovered_bytes"),
        ("used_items", "queued_items", "uncovered_items"),
    ] {
        ensure!(
            num(line, queued)?.checked_add(num(line, uncovered)?) == Some(num(line, used)?),
            "queue/uncovered accounting conflict: {line}"
        );
    }
    Ok(())
}

/// Three 22 MiB splits fill one 64 MiB window. Nine of the twelve are placed
/// and three wait with the scan.
const FILLED: u64 = 3;
const WAITING: u64 = 3;

fn sends<'a>(
    fe: &'a [String],
    target: &'a StatementSplitBinding,
) -> impl Iterator<Item = &'a String> {
    fe.iter()
        .filter(move |line| line.contains(SEND) && matches_target(line, target))
}

/// Whether one held target took exactly one window of input and stopped there.
fn filled(fe: &[String], be: &str, target: &StatementSplitBinding) -> Result<bool> {
    let events: Vec<_> = be
        .lines()
        .filter(|line| matches_target(line, target))
        .collect();
    ensure!(
        !events.iter().any(|line| line.contains(DEQUEUE)),
        "a held queue dequeued before its release"
    );
    // The wait starts at placement, possibly before the first send.
    let Some(pause) = fe
        .iter()
        .find(|line| line.contains(PAUSE) && matches_target(line, target))
    else {
        return Ok(false);
    };
    validate_accounting(pause)?;
    let window = num(pause, "window_bytes")?;
    ensure!(
        num(pause, "suffix")? == WAITING
            && num(pause, "used_bytes")? + num(pause, "pending_bytes")? >= window,
        "a target with window space left splits with the scan: {pause}"
    );
    let mut sent = 0;
    let mut crossed = false;
    for line in sends(fe, target) {
        validate_accounting(line)?;
        let used = num(line, "used_bytes")?;
        ensure!(
            used < window && !crossed && field(line, "sealed")? == "false",
            "sent into a full window or sealed early: {line}"
        );
        crossed = used + num(line, "retained_bytes")? > window;
        sent += num(line, "selected")?;
    }
    ensure!(
        sent <= FILLED && crossed == (sent == FILLED),
        "the third split must cross the window"
    );
    Ok(crossed
        && events.iter().any(|line| {
            line.contains(OFFER) && num(line, "queued_bytes").is_ok_and(|bytes| bytes >= window)
        }))
}

/// Every worker is held and every window is full.
pub(super) fn stopped(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
) -> Result<Option<(Vec<StatementSplitBinding>, Vec<String>)>> {
    let mut targets = Vec::new();
    for index in 0..WORKERS {
        let Some(target) = context
            .handle()
            .selected_split_hold(index, &selected.token)?
        else {
            return Ok(None);
        };
        targets.push(target);
    }
    let fe = frontend(context, selected)?;
    for (index, target) in targets.iter().enumerate() {
        let log = context.handle().be_stdout_contents(index, usize::MAX)?;
        if !filled(&fe, &log, target)? {
            return Ok(None);
        }
    }
    Ok(Some((targets, fe)))
}

/// The released target takes the scan's whole remainder after real dequeues.
/// The others are sealed while their windows are still full.
pub(super) fn resumed(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    held: &[StatementSplitBinding],
) -> Result<Option<Value>> {
    let fe = frontend(context, selected)?;
    let mut seals = Vec::new();
    for (index, target) in held.iter().enumerate().filter(|(i, _)| *i != TARGET) {
        let log = context.handle().be_stdout_contents(index, usize::MAX)?;
        ensure!(
            !log.lines()
                .any(|line| line.contains(DEQUEUE) && matches_target(line, target)),
            "a queue still held on backend {index} dequeued"
        );
        let mut later =
            sends(&fe, target).skip_while(|line| field(line, "sealed").ok() != Some("true"));
        let Some(seal) = later.next() else {
            return Ok(None);
        };
        ensure!(
            num(seal, "selected")? == 0
                && num(seal, "used_bytes")? >= num(seal, "window_bytes")?
                && num(seal, "suffix")? == 0
                && later.next().is_none(),
            "a full target must receive one seal without input: {seal}"
        );
        seals.push(seal.clone());
    }
    let target = &held[TARGET];
    let lines: Vec<_> = fe.iter().filter(|l| matches_target(l, target)).collect();
    let pause = lines
        .iter()
        .position(|l| l.contains(PAUSE))
        .context("missing original pause")?;
    let Some(resume) = lines.iter().position(|l| l.contains(RESUME)) else {
        return Ok(None);
    };
    ensure!(resume > pause, "resume before selected pause");
    let version = num(lines[resume], "version")?;
    ensure!(
        version > num(lines[pause], "version")?
            && num(lines[resume], "used_bytes")? < num(lines[resume], "window_bytes")?,
        "resume did not use new capacity"
    );
    let through =
        watermark(lines[resume], "dequeued_through")?.context("no actual dequeue on resume")?;
    let log = context.handle().be_stdout_contents(TARGET, usize::MAX)?;
    let dequeued = log
        .lines()
        .filter(|line| line.contains(DEQUEUE) && matches_target(line, target))
        .map(|line| watermark(line, "dequeued")?.context("dequeue without evidence"))
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        dequeued.contains(&through)
            && lines.iter().any(|line| line.contains(ADOPT)
                && num(line, "version").ok() == Some(version)
                && watermark(line, "dequeued_through").ok() == Some(Some(through))),
        "resume was not based on the original queue's adopted dequeue"
    );
    // The worker takes one split at a time, so the remainder may need several
    // sends and the seal may travel alone.
    let mut next = lines[..resume]
        .iter()
        .filter(|l| l.contains(SEND))
        .map(|l| num(l, "last"))
        .next_back()
        .context("missing sends before the pause")??
        + 1;
    let mut remainder = 0;
    let mut sealed = false;
    let mut suffix = Vec::new();
    for line in lines[resume + 1..].iter().filter(|l| l.contains(SEND)) {
        ensure!(!sealed, "sent after the seal: {line}");
        sealed = field(line, "sealed")? == "true";
        let selected = num(line, "selected")?;
        if selected > 0 {
            ensure!(
                num(line, "first")? == next && num(line, "last")? == next + selected - 1,
                "resumed input is not contiguous: {line}"
            );
            next += selected;
        }
        remainder += selected;
        suffix.push(line);
    }
    ensure!(
        remainder <= WAITING,
        "resumed more than the scan still held"
    );
    if !sealed {
        return Ok(None);
    }
    ensure!(
        remainder == WAITING,
        "the released target was sealed before it took the remainder"
    );
    Ok(Some(
        json!({"dequeued":dequeued,"adopted":version,"resume":lines[resume],"suffix":suffix,"sealed_while_full":seals}),
    ))
}

fn verify_delivery(be: &[&str], fe: &[String], anchor: &str) -> Result<Vec<u64>> {
    let mut seen = BTreeSet::new();
    let mut dequeues = Vec::new();
    let mut through = None;
    let mut sealed = false;
    for &line in be.iter().filter(|l| same_queue(l, anchor)) {
        if line.contains(DEQUEUE) {
            let item = watermark(line, "dequeued")?.context("dequeue without evidence")?;
            ensure!(
                seen.insert(item),
                "duplicate physical consumption of {item}"
            );
            dequeues.push(item);
        }
        if line.contains(OFFER) {
            through = watermark(line, "received")?;
            let current = field(line, "sealed")? == "true";
            ensure!(!sealed || current, "input reopened after sealing");
            sealed = current;
        }
    }
    ensure!(
        !dequeues.is_empty() && sealed && dequeues.iter().max().copied() == through,
        "missing dequeue or natural terminal input for {anchor}"
    );
    let latest = fe
        .iter()
        .filter(|l| l.contains(ADOPT) && same_queue(l, anchor))
        .max_by_key(|l| num(l, "version").ok())
        .context("missing corresponding adopted status")?;
    ensure!(
        watermark(latest, "dequeued_through")? == through
            && watermark(latest, "received_through")? == through
            && num(latest, "queued_items")? == 0
            && num(latest, "queued_bytes")? == 0,
        "last adopted FE status differs from final BE dequeue: {latest}"
    );
    Ok(dequeues)
}

fn queues<'a>(log: &'a str, binding: &StatementExecutionBinding) -> Vec<&'a str> {
    let id = execution(binding);
    log.lines()
        .filter(|l| {
            [OFFER, DEQUEUE, CLOSE].iter().any(|m| l.contains(*m))
                && field(l, "execution_id").ok() == Some(id.as_str())
                && field(l, "backend").ok() == Some(binding.worker_process_id.as_str())
        })
        .collect()
}

pub(in crate::scenarios) fn verify_dop(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    added: &[String],
    dop: i32,
) -> Result<()> {
    let fe = frontend(context, selected)?;
    let mut evidence = Vec::new();
    for (i, log) in added.iter().enumerate() {
        let Some(binding) = context.handle().selected_execution_observation_binding(
            i,
            READER,
            &selected.token,
            None,
        )?
        else {
            continue;
        };
        let events = queues(log, &binding);
        if let Some(&anchor) = events.iter().find(|l| l.contains(DEQUEUE)) {
            let consumed = verify_delivery(&events, &fe, anchor)?;
            evidence.push(json!({"binding":binding,"queue":events,"dequeued":consumed}));
        }
    }
    ensure!(
        evidence.len() >= 2,
        "missing distributed DOP dequeue evidence"
    );
    write(
        context.scenario_root().join(format!(
            "dop-{dop}-{}-window.json",
            evidence
                .iter()
                .filter_map(|v| v["dequeued"].as_array())
                .map(Vec::len)
                .sum::<usize>()
        )),
        json!({"frontend":fe,"backends":evidence}),
    )
}

fn verify_single_flight(log: &str, anchor: &str, expected: usize) -> Result<Value> {
    let key = field(anchor, "task_key")?;
    let instance = field(anchor, "instance")?;
    let execution = field(anchor, "execution_id")?
        .rsplit_once(':')
        .context("attempt")?
        .0;
    let node = field(anchor, "plan_node")?;
    let attempt = field(anchor, "attempt")?;
    let prepared = log
        .lines()
        .find(|l| l.contains(DOP) && field(l, "task_key").ok() == Some(key))
        .context("missing prepared scan Task")?;
    ensure!(
        num(prepared, "dop")? > 1,
        "single flight requires parallel drivers"
    );
    let mut groups = BTreeMap::new();
    let mut blocks = 0;
    let mut payload = 0;
    for line in log.lines().filter(|l| {
        l.contains(INDEX)
            && field(l, "task").ok() == Some(instance)
            && field(l, "execution_id").ok() == Some(execution)
            && field(l, "plan_node").ok() == Some(node)
            && field(l, "attempt").ok() == Some(attempt)
    }) {
        let decode = num(line, "decode")?;
        let group = num(line, "group")?;
        match field(line, "phase")? {
            "open" => ensure!(
                groups.insert(decode, (group, false)).is_none(),
                "duplicate physical open for decode {decode}"
            ),
            "complete" => {
                let record = groups.get_mut(&decode).context("completion without open")?;
                ensure!(
                    *record == (group, false) && num(line, "ready")? == 1,
                    "duplicate or incomplete application for {decode}"
                );
                record.1 = true;
                blocks = blocks.max(num(line, "blocks")?);
                payload = payload.max(num(line, "payload")?);
            }
            _ => anyhow::bail!("failed or cancelled equality group: {line}"),
        }
    }
    ensure!(
        groups.len() == expected && groups.values().all(|(_, ready)| *ready) && blocks > 0,
        "expected {expected} independently completed delete groups for {anchor}, observed {}",
        groups.len()
    );
    Ok(
        json!({"prepared":prepared,"max_blocks":blocks,"max_payload":payload,"completed":groups.len()}),
    )
}

fn verify_replay(fe: &[String], anchor: &str, accepted: &[&str]) -> Result<()> {
    let sends: Vec<_> = fe
        .iter()
        .filter(|l| same_queue(l, anchor) && l.contains(SEND))
        .collect();
    ensure!(
        sends.len() == 2
            && num(sends[0], "remaining")? == 3
            && num(sends[0], "selected")? == 2
            && num(sends[1], "remaining")? == 1
            && num(sends[1], "selected")? == 1
            && field(sends[0], "sealed")? == "false"
            && field(sends[1], "sealed")? == "true",
        "expected a single ordered batch split two plus one"
    );
    let quote = num(sends[0], "quote_bytes")?;
    ensure!(
        (32 * MIB..=40 * MIB).contains(&quote)
            && (16 * MIB..18 * MIB).contains(&num(sends[1], "quote_bytes")?),
        "the first pair must fit together"
    );
    let wire: Vec<_> = fe
        .iter()
        .filter(|l| l.contains(WIRE) && same_queue(l, anchor))
        .collect();
    ensure!(
        wire.len() == 3
            && field(wire[0], "sealed")? == "false"
            && field(wire[1], "sealed")? == "true",
        "expected the first attempt and exactly one terminal replay"
    );
    ensure!(
        field(wire[0], "operation")? != field(wire[1], "operation")?,
        "first and terminal segment share an operation"
    );
    for name in [
        "operation",
        "first",
        "last",
        "request_bytes",
        "operation_bytes",
        "fingerprint",
        "sealed",
    ] {
        ensure!(
            field(wire[1], name)? == field(wire[2], name)?,
            "terminal retransmission changed {name}"
        );
    }
    for (line, send) in wire[..2].iter().zip(sends) {
        ensure!(
            num(line, "first")? == num(send, "first")?
                && num(line, "last")? == num(send, "last")?
                && num(line, "request_bytes")? <= 40 * MIB
                && num(line, "operation_bytes")? <= num(send, "quote_bytes")?,
            "wire attempt differs from admitted ordered segment"
        );
    }
    let last = field(wire[1], "operation")?;
    let terminal: Vec<_> = accepted
        .iter()
        .filter(|l| field(l, "operation").ok() == Some(last))
        .collect();
    ensure!(
        terminal.len() == 1
            && num(terminal[0], "enqueued")? == 1
            && num(terminal[0], "duplicate")? == 0
            && field(terminal[0], "logical_seal")? == "true",
        "the retransmission must not enter the execution queue again"
    );
    Ok(())
}

fn verify_hold(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    index: usize,
    target: &StatementSplitBinding,
) -> Result<()> {
    let log = context.handle().be_log_contents(index)?;
    let phases = log
        .lines()
        .filter(|l| {
            l.contains(markers::TASK_SPLIT_CONSUMPTION_HOLD)
                && matches_target(l, target)
                && field(l, "token").ok() == Some(selected.token.as_str())
        })
        .map(|l| field(l, "phase"))
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        phases == ["reserved", "released"],
        "missing original consumption gate reservation or release on backend {index}: {phases:?}"
    );
    Ok(())
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    name: &str,
    case: &Value,
    added: &[String],
    held: &[StatementSplitBinding],
) -> Result<()> {
    let fe = frontend(context, selected)?;
    let root = context.scenario_root().to_path_buf();
    write(root.join(format!("{name}-frontend.json")), json!(fe))?;
    if name == "affinity" {
        let (_, mut ranges) = crate::scenarios::iceberg_cache_affinity::expected(case)?;
        let log = context.handle().fe_log_contents()?;
        for event in log.lines().filter(|l| {
            l.contains(markers::TASK_SPLIT_PLACEMENT)
                && field(l, "token").ok() == Some(selected.token.as_str())
        }) {
            let i = ranges
                .remove(field(event, "range_key")?)
                .context("unknown or duplicate pressure split")?;
            let preferred = format!("be-{i}");
            let mut seen = 0;
            for target in field(event, "targets")?.split(',') {
                let parts = target.split(':').collect::<Vec<_>>();
                ensure!(
                    parts.len() == 9 && parts[3].parse::<bool>()? == (parts[0] == preferred),
                    "unexpected affinity"
                );
                seen += 1;
            }
            ensure!(seen == 3, "incomplete frozen target set");
        }
        ensure!(ranges.is_empty(), "incomplete pressure placement");
    }
    let mut total = 0;
    let mut target_checked = false;
    let mut results = vec![];
    let files = case["java_tasks"]
        .as_array()
        .context("Java scan tasks")?
        .len();
    let delete_count = case["deletes"]
        .as_array()
        .context("delete inventory")?
        .len();
    for (i, log) in added.iter().enumerate() {
        let Some(binding) = context.handle().selected_execution_observation_binding(
            i,
            READER,
            &selected.token,
            None,
        )?
        else {
            continue;
        };
        let events = queues(log, &binding);
        let Some(&anchor) = events.iter().find(|l| l.contains(DEQUEUE)) else {
            continue;
        };
        let consumed = verify_delivery(&events, &fe, anchor)?;
        let task = field(anchor, "task_key")?;
        let node = field(anchor, "plan_node")?;
        let accepted: Vec<_> = log
            .lines()
            .filter(|l| {
                l.contains(ACCEPTED)
                    && field(l, "task_key").ok() == Some(task)
                    && field(l, "plan_node").ok() == Some(node)
            })
            .collect();
        let mut seals = 0;
        let mut inserted = 0;
        let mut messages = vec![];
        for line in &accepted {
            if field(line, "logical_seal")? == "true" {
                seals += 1;
            }
            let count = num(line, "enqueued")?;
            if count == 0 {
                continue;
            }
            inserted += count;
            let sizes = field(line, "split_bytes")?
                .split(',')
                .map(str::parse::<u64>)
                .collect::<Result<Vec<_>, _>>()?;
            ensure!(
                sizes.len() == count as usize,
                "unexpected mixed duplicate in a fresh segment"
            );
            messages.extend(sizes);
        }
        ensure!(
            seals == 1 && inserted == consumed.len() as u64,
            "missing one physical admission per delivered input or unique seal"
        );
        let sends: Vec<_> = fe
            .iter()
            .filter(|l| {
                l.contains(SEND) && same_queue(l, anchor) && num(l, "selected").is_ok_and(|n| n > 0)
            })
            .collect();
        let mut expected = Vec::new();
        for line in &sends {
            validate_accounting(line)?;
            let (first, last) = (num(line, "first")?, num(line, "last")?);
            ensure!(
                first <= last
                    && last - first + 1 == num(line, "selected")?
                    && last - first < files as u64,
                "bad ordered sequence range"
            );
            expected.extend(first..=last);
        }
        let mut actual = consumed.clone();
        actual.sort_unstable();
        ensure!(
            expected == actual,
            "the selected FE and BE sequence sets differ"
        );
        let mut single_flight = Value::Null;
        if name == "single" {
            ensure!(
                messages.len() == 1
                    && (48 * MIB..50 * MIB).contains(&messages[0])
                    && sends.len() == 1
                    && num(sends[0], "retained_bytes")? > 48 * MIB
                    && num(sends[0], "quote_bytes")? <= 64 * MIB,
                "expected one indivisible 49 MiB split"
            );
            let wire: Vec<_> = fe
                .iter()
                .filter(|l| l.contains(WIRE) && same_queue(l, anchor))
                .collect();
            ensure!(
                wire.len() == 1
                    && (messages[0]..=64 * MIB).contains(&num(wire[0], "request_bytes")?)
                    && num(wire[0], "first")? == num(wire[0], "last")?,
                "missing complete single-item wire observation"
            );
        } else if name == "affinity" {
            let target = held.first().context("missing held target")?;
            if i == target.statement.backend_index {
                ensure!(
                    matches_target(anchor, target) && consumed.len() >= FILLED as usize,
                    "wrong held queue"
                );
                verify_hold(context, selected, i, target)?;
                target_checked = true;
            }
        } else if name == "pressure" {
            ensure!(
                delete_count > 1024 && consumed.len() > 1,
                "no repeated demand for the large closure"
            );
            single_flight = verify_single_flight(log, anchor, delete_count)?;
            let target = held.get(i).context("missing hold binding")?;
            ensure!(
                target.statement == binding
                    && matches_target(anchor, target)
                    && consumed.len() as u64 == FILLED + if i == TARGET { WAITING } else { 0 },
                "held target differs from consuming queue"
            );
            verify_hold(context, selected, i, target)?;
            target_checked |= i == TARGET;
        } else if name == "replay" && i == TARGET {
            ensure!(
                messages.len() == 3
                    && messages.iter().all(|n| (16 * MIB..18 * MIB).contains(n))
                    && messages.iter().sum::<u64>() > 40 * MIB,
                "the selected Task did not receive three 17 MiB splits"
            );
            verify_replay(&fe, anchor, &accepted)?;
            target_checked = true;
        }
        total += consumed.len();
        results.push(
            json!({"binding":binding,"backend":i,"dequeues":consumed,"messages":messages,
            "queues":events,"accepted":accepted,"single_flight":single_flight}),
        );
    }
    ensure!(
        total == files && (name == "single" || target_checked),
        "incomplete delivery evidence for {name}"
    );
    write(root.join(format!("{name}-backends.json")), json!(results))
}

/// A single held queue must retain its entire window while a real peer
/// receives a range for which the held installation was the first choice.
pub(super) fn overflow(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    case: &Value,
) -> Result<Option<(StatementSplitBinding, Vec<String>)>> {
    let (i, ranks) = crate::scenarios::iceberg_cache_affinity::expected(case)?;
    let Some(target) = context.handle().selected_split_hold(i, &selected.token)? else {
        return Ok(None);
    };
    let log = context.handle().be_stdout_contents(i, usize::MAX)?;
    ensure!(
        !log.lines()
            .any(|l| l.contains(DEQUEUE) && matches_target(l, &target)),
        "held target dequeued"
    );
    let fe = frontend(context, selected)?;
    let sent = sends(&fe, &target)
        .map(|l| num(l, "retained_bytes"))
        .sum::<Result<u64>>()?;
    let all = context.handle().fe_log_contents()?;
    for event in all.lines().filter(|l| {
        l.contains(markers::TASK_SPLIT_PLACEMENT)
            && field(l, "token").ok() == Some(selected.token.as_str())
    }) {
        if ranks.get(field(event, "range_key")?) != Some(&i)
            || field(event, "backend")? == target.statement.worker_process_id
        {
            continue;
        }
        let window = num(event, "window_bytes")?;
        let record = field(event, "targets")?
            .split(',')
            .find(|s| s.split(':').nth(1) == Some(target.statement.worker_process_id.as_str()))
            .context("missing preferred process")?;
        let fields = record.split(':').collect::<Vec<_>>();
        ensure!(
            fields.len() == 9
                && fields[3..6] == ["true", "false", "true"]
                && fields[8].parse::<u64>()? >= window,
            "spill before full window"
        );
        if sent < window {
            return Ok(None);
        }
        if fe.iter().any(|l| {
            l.contains(SEND) && same_queue(l, event) && num(l, "selected").is_ok_and(|n| n > 0)
        }) {
            let mut evidence = fe;
            evidence.push(event.to_owned());
            return Ok(Some((target, evidence)));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    const QUEUE: &str = "execution_id=4:9:1 stage=2 task=1 plan_node=3 attempt=1 backend=b0";

    #[test]
    fn adopts_only_the_same_nodes_dequeue_and_rejects_double_consumption() {
        let offer = format!("{OFFER} {QUEUE} received=Some(8) sealed=true");
        let dequeue = format!("{DEQUEUE} {QUEUE} dequeued=Some(8)");
        let adopted = format!(
            "{ADOPT} {QUEUE} version=6 received_through=Some(8) dequeued_through=Some(8) queued_items=0 queued_bytes=0"
        );
        let evidence = [offer.as_str(), dequeue.as_str()];
        let control = std::slice::from_ref(&adopted);
        assert_eq!(verify_delivery(&evidence, control, &dequeue).unwrap(), [8]);
        assert!(verify_delivery(&[&offer, &dequeue, &dequeue], control, &dequeue).is_err());
        assert!(
            verify_delivery(&evidence, &[adopted.replace("node=3", "node=4")], &dequeue).is_err()
        );
        assert!(
            verify_delivery(
                &evidence,
                &[adopted.replace("dequeued_through=Some(8)", "dequeued_through=None")],
                &dequeue
            )
            .is_err()
        );
    }

    #[test]
    fn replay_requires_the_same_complete_message_and_one_logical_seal() {
        let terminal = format!(
            "{WIRE} {QUEUE} first=3 last=3 operation=second fingerprint=d3 sealed=true request_bytes=17825844 operation_bytes=17825840"
        );
        let mut fe = vec![
            format!(
                "{SEND} {QUEUE} remaining=3 selected=2 sealed=false first=1 last=2 quote_bytes=35651600"
            ),
            format!(
                "{SEND} {QUEUE} remaining=1 selected=1 sealed=true first=3 last=3 quote_bytes=17825844"
            ),
            format!(
                "{WIRE} {QUEUE} first=1 last=2 operation=first fingerprint=d12 sealed=false request_bytes=35651600 operation_bytes=35651596"
            ),
            terminal.clone(),
            terminal.clone(),
        ];
        let installed = "operation=second enqueued=1 duplicate=0 logical_seal=true";
        let repeated = "operation=second enqueued=0 duplicate=1 logical_seal=false";
        verify_replay(&fe, QUEUE, &[installed]).unwrap();
        assert!(verify_replay(&fe, QUEUE, &[installed, repeated]).is_err());
        assert!(verify_replay(&fe, QUEUE, &[installed, installed]).is_err());
        fe[4] = terminal.replace("fingerprint=d3", "fingerprint=d4");
        assert!(verify_replay(&fe, QUEUE, &[installed]).is_err());
    }
}
