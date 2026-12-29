// SPDX-License-Identifier: Apache-2.0

use super::super::SelectedStatement;
use super::*;
use crate::scenarios::trino_protocol::{MarkedTask, marker_value};
use node_execution::{field, marked, wait};
use novarocks_observation_markers::{self as mark, ObservationAction};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub(super) const SOURCE: &str = file!();

pub(super) struct Execution {
    high: i64,
    low: i64,
    worker: String,
}
impl Execution {
    fn id(&self) -> String {
        format!("{}:{}:1", self.high, self.low)
    }
}
fn binding(context: &mut ScenarioContext, token: &str, worker: usize) -> Result<Execution> {
    let b = context
        .handle()
        .selected_execution_observation_binding(
            worker,
            ObservationAction::TaskProtocol.as_str(),
            token,
            Some(1),
        )?
        .context("missing original Task observation")?;
    ensure!(
        b.process()? == context.handle().worker_process_id(worker)? && b.attempt_id == 1,
        "changed Task process or attempt"
    );
    Ok(Execution {
        high: b.query_id_hi,
        low: b.query_id_lo,
        worker: b.process()?.to_string(),
    })
}
fn events(log: &str, token: &str) -> Result<Vec<Value>> {
    let mut out = Vec::<Value>::new();
    for line in log.split_inclusive('\n').filter(|line| {
        line.ends_with('\n')
            && marked(line, mark::ADMISSION_MEMORY)
            && field(line, "token") == Some(token)
    }) {
        let (_, body) = line
            .split_once(" event=")
            .context("missing admission event")?;
        out.push(serde_json::from_str(body)?);
    }
    out.sort_by_key(|e| e["sequence"].as_u64());
    ensure!(
        out.windows(2)
            .all(|p| p[0]["sequence"].as_u64() < p[1]["sequence"].as_u64()
                && p[0]["process"] == p[1]["process"]
                && p[0]["request"] == p[1]["request"]),
        "admission events changed identity or sequence"
    );
    Ok(out)
}
fn rounds(log: &str) -> Result<BTreeMap<u64, Value>> {
    let mut out = BTreeMap::new();
    for line in log
        .split_inclusive('\n')
        .filter(|l| l.ends_with('\n') && l.contains(mark::CLUSTER_MEMORY_ROUND))
    {
        let Some(hex) = field(line, "evidence_hex") else {
            continue;
        };
        ensure!(
            hex.is_ascii() && hex.len() % 2 == 0,
            "invalid cluster memory evidence"
        );
        let bytes = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16))
            .collect::<Result<Vec<_>, _>>()?;
        let round: Value = serde_json::from_slice(&bytes)?;
        if round["published"] == true {
            out.insert(round["version"].as_u64().context("version")?, round);
        }
    }
    Ok(out)
}
struct Report {
    used: u64,
    capacity: u64,
    members: BTreeSet<(String, (u64, u64))>,
}
fn report(round: &Value, key: &Execution) -> Result<Report> {
    let mut r = Report {
        used: 0,
        capacity: 0,
        members: BTreeSet::new(),
    };
    for n in round["nodes"].as_array().context("missing members")? {
        ensure!(
            n["completed"] == true
                && n["fresh"] == true
                && n["usable"] == true
                && n["last_success_us"].is_u64(),
            "incomplete original report: {n}"
        );
        let capacity = n["capacity"].as_u64().context("missing capacity")?;
        ensure!(
            n["accounted"].as_i64().context("missing accounted")? < capacity as i64,
            "pool full"
        );
        r.capacity += capacity;
        r.members.insert((
            n["process"].as_str().context("process")?.to_owned(),
            serde_json::from_value(n["membership"].clone())?,
        ));
        for q in n["balances"].as_array().context("no balance report")? {
            if q[0] == key.high && q[1] == key.low {
                r.used += q[2].as_i64().context("signed balance")?.max(0) as u64;
            }
        }
    }
    ensure!(
        r.members.len() == 3 && r.members.iter().any(|(w, _)| w == &key.worker),
        "incomplete membership"
    );
    Ok(r)
}
fn applied(event: &Value, round: &Value, key: &Execution) -> Result<Report> {
    let r = report(round, key)?;
    let view = &event["view"];
    let g = &event["levels"][0];
    ensure!(
        view["members"] == 3
            && view["sampled"] == 3
            && view["retained"] == 0
            && view["capacity"] == r.capacity
            && event["path"] == json!(["batch"])
            && g["used"] == r.used
            && g["limit"] == LIMIT
            && g["memory"] == (r.used > LIMIT)
            && g["cpu"] == false
            && g["scan"] == false
            && g["concurrency"] == false
            && g["running"] == 1,
        "committed admission differs from original Worker reports (used={} capacity={}): {event}",
        r.used,
        r.capacity
    );
    Ok(r)
}
pub(super) fn high(context: &mut ScenarioContext, token: &str, default: bool) -> Result<Execution> {
    let key = binding(context, token, 1)?;
    ensure!(
        binding(context, token, 0)?.id() == key.id(),
        "branches have separate executions"
    );
    // The harness concatenates generations. Start after both replacement
    // bindings so even a reused publication version belongs to this FE.
    let offset = if default {
        context.handle().fe_log_contents()?.len()
    } else {
        0
    };
    loop {
        let log = context.handle().fe_log_contents()?;
        let published = rounds(&log[offset..])?;
        if default {
            if let Some((version, r)) = published.last_key_value() {
                let sample = report(r, &key)?;
                if sample.used > LIMIT {
                    context.action(format!(
                        "default high version {version} used {} capacity {}",
                        sample.used, sample.capacity
                    ));
                    return Ok(key);
                }
            }
        } else {
            for event in events(&log, token)?
                .iter()
                .rev()
                .filter(|e| e["kind"] == "Applied")
            {
                if let Some(raw) = published.get(
                    &event["view"]["version"]
                        .as_u64()
                        .context("missing version")?,
                ) && event["levels"][0]["memory"] == true
                {
                    let sample = applied(event, raw, &key)?;
                    context.action(format!("confirmed high used {}: {event}", sample.used));
                    return Ok(key);
                }
            }
        }
        wait(context, "waiting for complete high balance")?;
    }
}
pub(super) fn unstarted(context: &mut ScenarioContext, token: &str) -> Result<()> {
    for worker in 0..REQUIRED_BACKENDS {
        ensure!(
            context
                .handle()
                .selected_execution_observation_binding(
                    worker,
                    ObservationAction::TaskProtocol.as_str(),
                    token,
                    Some(1)
                )?
                .is_none(),
            "waiting query started execution on Worker {worker}"
        );
    }
    Ok(())
}

pub(super) fn recovery(
    context: &mut ScenarioContext,
    [main, cancelled, second]: [&str; 3],
    key: &Execution,
    info: &Value,
) -> Result<()> {
    let log = context.handle().fe_log_contents()?;
    let records = events(&log, second)?;
    let starts: Vec<_> = records.iter().filter(|e| e["kind"] == "Granted").collect();
    let [start] = starts.as_slice() else {
        anyhow::bail!("expected one successor grant: {records:?}")
    };
    let grant = &info["nova"]["resourceGroupGrant"];
    let relief = &grant["groups"][0]["lastRelief"];
    ensure!(
        start["source"] == "Refresh"
            && start["update"] == grant["sequence"]
            && grant["source"] == "refresh"
            && relief["memory"] == true
            && relief["sequence"] == start["update"],
        "wrong relief: {grant}"
    );
    let withdrawn = events(&log, cancelled)?;
    unstarted(context, cancelled)?;
    ensure!(
        withdrawn
            .iter()
            .filter(|e| e["kind"] == "Withdrawn")
            .count()
            == 1
            && !withdrawn.iter().any(|e| e["kind"] == "Granted"),
        "cancelled request escaped"
    );
    ensure!(
        !events(&log, main)?.iter().any(|e| e["kind"] == "Returned"),
        "holder returned before recovery"
    );
    let reports = rounds(&log)?;
    let mut previous = None;
    let mut crossed = false;
    for e in records.iter().take_while(|e| e["kind"] != "Granted") {
        let raw = reports
            .get(
                &e["view"]["version"]
                    .as_u64()
                    .context("missing report version")?,
            )
            .context("missing matching raw round")?;
        let r = applied(e, raw, key)?;
        if let Some(prior) = previous.as_ref() {
            ensure!(prior == &r.members, "membership changed");
        }
        previous = Some(r.members);
        ensure!(!crossed, "waiter missed the first eligible application");
        if r.used <= LIMIT {
            ensure!(
                e["kind"] == "Applied"
                    && e["update"] == start["update"]
                    && e["sequence"].as_u64() < start["sequence"].as_u64(),
                "grant not caused by this update"
            );
            crossed = true;
        }
        context.action(format!("replayed memory application: {e}"));
    }
    ensure!(crossed, "missing first low application");
    let next = binding(context, second, 1)?;
    let be = context.handle().be_log_contents(1)?;
    ensure!(
        next.worker == key.worker
            && next.id() != key.id()
            && be.lines().any(|l| marked(l, mark::TASK_CREATE_APPLIED)
                && field(l, "execution_id") == Some(next.id().as_str())
                && field(l, "backend") == Some(next.worker.as_str())),
        "missing successor creation on B"
    );
    ensure!(
        !be.lines().any(|l| marked(l, mark::REGEXP_SEARCH_PROGRESS)
            && field(l, "execution_id") == Some(key.id().as_str())),
        "original B already progressed"
    );
    Ok(())
}

pub(super) fn progress(context: &mut ScenarioContext, key: &Execution) -> Result<()> {
    let log = context.handle().be_log_contents(1)?;
    let line = log
        .lines()
        .find(|l| {
            marked(l, mark::REGEXP_SEARCH_PROGRESS)
                && field(l, "execution_id") == Some(key.id().as_str())
        })
        .context("original B never progressed")?;
    let task = field(line, "task_key").context("missing task for regexp search")?;
    ensure!(
        marker_value(line, "offset=")?.parse::<u64>()? > 0
            && log.lines().any(|l| marked(l, mark::TASK_PREPARED_DOP)
                && field(l, "task_key") == Some(task)
                && field(l, "execution_id") == Some(key.id().as_str())
                && field(l, "backend") == Some(key.worker.as_str())),
        "missing original search progress"
    );
    context.action(format!("original B computation: {line}"));
    Ok(())
}

pub(super) fn held(context: &mut ScenarioContext, token: &str) -> Result<String> {
    loop {
        let log = context.handle().be_log_contents(1)?;
        if let Some(line) = log.lines().find(|l| {
            marked(l, mark::CONNECTOR_READER_CLOSE_HELD) && field(l, "token") == Some(token)
        }) {
            return Ok(line.to_owned());
        }
        wait(context, "waiting for original reader close")?;
    }
}

pub(super) fn exit(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    pending: &Value,
    detail: impl Fn() -> Result<Value>,
) -> Result<()> {
    let line = held(context, &selected.token)?;
    let task = MarkedTask::parse(&line)?;
    let key = binding(context, &selected.token, 1)?;
    let node = marker_value(&line, "plan_node=")?.parse::<u64>()?;
    let _split = marker_value(&line, "split_sequence=")?.parse::<u64>()?;
    ensure!(
        marker_value(&line, "execution_id=")? == key.id()
            && marker_value(&line, "backend=")? == key.worker,
        "reader changed identity"
    );
    task.require_pending(pending)?;
    context
        .handle()
        .end_selected_query_lifecycle_fault(1, CLOSE, &selected.token)?;
    loop {
        if let Some((_, t)) = task.find(&detail()?)
            && t["observation"]["state"] == "settled"
        {
            let scan = t["operatorSummaries"]
                .as_array()
                .context("operators")?
                .iter()
                .find(|op| op["operatorKind"] == "scan" && op["planNodeId"] == node)
                .context("missing original scan")?;
            let metrics = &scan["metrics"];
            ensure!(
                t["exitCounters"]["version"].is_u64()
                    && metrics["readerOpens"]
                        .as_u64()
                        .is_some_and(|count| count > 0)
                    && metrics["readerOpens"] == metrics["readerCloses"],
                "reader did not exit: {t}"
            );
            break;
        }
        wait(context, "await actual reader exit")?;
    }
    loop {
        let [expired, completed] =
            context
                .handle()
                .i4_node_execution_records(1, &selected.token, 1)?;
        ensure!(expired.is_none(), "reader abandoned");
        if let Some(line) = completed {
            ensure!(
                marked(&line, mark::NODE_EXECUTION_TERMINATION_COMPLETED)
                    && marker_value(&line, "execution_id=")? == key.id()
                    && marker_value(&line, "backend=")? == key.worker
                    && marker_value(&line, "cause=")? == "QUERY_FAILED",
                "wrong NodeExecution receipt: {line}"
            );
            context.action(line);
            return Ok(());
        }
        wait(context, "await original abort receipt")?;
    }
}
