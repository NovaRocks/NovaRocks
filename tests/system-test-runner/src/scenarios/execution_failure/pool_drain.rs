// SPDX-License-Identifier: Apache-2.0
//! Progress must occur on an original stream and Root queue inside the
//! same growth wait. Successful paging or a replay alone proves neither.
use super::{probe::*, *};
use novarocks_observation_markers::{
    EXCHANGE_CREDIT_ADVANCED, EXCHANGE_GRANT_ONLY_PROBE, EXCHANGE_SNAPSHOT, EXCHANGE_UNIT_APPLIED,
    EXCHANGE_WINDOW_OPENED, ROOT_QUEUE_PROGRESS, TASK_PREPARED_DOP,
};

pub(super) fn declaration() -> ScenarioDeclaration {
    let mut d = ScenarioDeclaration::member(file!());
    d.owned_inputs.extend(
        ScenarioDeclaration::container(crate::scenarios::rpc_ingress::receive::INPUT).owned_inputs,
    );
    d
}
pub(super) const LAYOUT: Layout = budget::LAYOUT;
pub(super) const CORRECTION: Layout = budget::LAYOUT;
const KEYS: i64 = budget::KEYS as i64;
// memory_c is the last UNION branch. The singleton gather runs on memory_a.
pub(super) const SOURCE: usize = 2;
pub(super) const HOLD: &str =
    novarocks_dev_controls::QueryLifecycleFaultKind::ExchangeDeliverBeforeDemandHold.as_str();

pub(super) fn release(context: &mut ScenarioContext, token: &str, cleanup: bool) -> Result<()> {
    let owner = context.handle();
    match owner.armed_query_lifecycle_fault_token(SOURCE, HOLD)? {
        Some(original) if original == token => {
            owner.end_selected_query_lifecycle_fault(SOURCE, HOLD, token)
        }
        None if cleanup => Ok(()),
        _ => anyhow::bail!("missing or unrelated remote demand hold"),
    }
}

// The sender identifies both Tasks by ordinal, whereas the receiver logs
// their keys. Join only through the original process's preparation record.
fn task_key(log: &str, dispatch: &Value, side: &str) -> Result<String> {
    let stage = format!("{side}_stage");
    let task = format!("{side}_task");
    let row = records(log, &[TASK_PREPARED_DOP])
        .into_iter()
        .find(|row| {
            row["execution_id"] == dispatch["execution_id"]
                && row["backend"] == dispatch[side]
                && row["stage"] == dispatch[&stage]
                && row["task"] == dispatch[&task]
        })
        .with_context(|| format!("missing prepared {side} Task for {dispatch}"))?;
    let (high, low) = row["task_key"]
        .as_str()
        .and_then(|key| key.split_once(':'))
        .context("missing prepared Task key")?;
    Ok(novarocks_cluster_types::UniqueId::new(
        u64::from_str_radix(high, 16)? as i64,
        u64::from_str_radix(low, 16)? as i64,
    )
    .to_uuid_string())
}

pub(super) fn await_dispatch(
    context: &mut ScenarioContext,
    client: &Client,
    check: &Check,
    initial_source: &str,
    initial_receiver: &str,
) -> Result<Value> {
    let token = &client.selected.token;
    loop {
        ensure!(
            !client.reader.is_finished(),
            "read ended before remote dispatch"
        );
        if context
            .handle()
            .selected_query_lifecycle_fault_hit(SOURCE, HOLD, token)?
        {
            let source = context.handle().be_current_log_contents(SOURCE)?;
            let source = since(&source, initial_source, true)?;
            if let Some(mut row) = records(source, &[EXCHANGE_GRANT_ONLY_PROBE])
                .into_iter()
                .find(|r| r["event"] == "before_demand_head")
            {
                let bytes = num(&row, "head_bytes")?;
                ensure!(
                    num(&row, "head_sequence")? == 1
                        && num(&row, "head_offset")? == 0
                        && bytes > 0
                        && bytes <= budget::WINDOW / 3,
                    "invalid original first Unit {row}"
                );
                for index in [SOURCE, 0] {
                    let binding = single_attempt::participant(context, &client.selected, index)?
                        .context("missing read participant")?;
                    ensure!(
                        row["execution_id"]
                            == format!("{}:{}:1", binding.query_id_hi, binding.query_id_lo)
                            && binding.worker_process_id == check.workers[index].to_string()
                            && row[if index == SOURCE {
                                "source"
                            } else {
                                "destination"
                            }] == binding.worker_process_id,
                        "unexpected remote dispatch {row}"
                    );
                }
                let receiver = context.handle().be_current_log_contents(0)?;
                let receiver = since(&receiver, initial_receiver, true)?;
                row["source_task_key"] = json!(task_key(source, &row, "source")?);
                row["destination_task_key"] = json!(task_key(receiver, &row, "destination")?);
                let Some(open) = records(receiver, &[EXCHANGE_SNAPSHOT])
                    .into_iter()
                    .find(|r| {
                        r["event"] == EXCHANGE_WINDOW_OPENED
                            && [
                                "execution_id",
                                "destination",
                                "destination_stage",
                                "destination_task",
                                "node_id",
                            ]
                            .iter()
                            .all(|k| !row[*k].is_null() && r[*k] == row[*k])
                    })
                else {
                    pause_for(context, Duration::from_millis(20))?;
                    continue;
                };
                check_window(&open, bytes)?;
                row["receiver_open"] = open;
                row["token"] = json!(token);
                return Ok(row);
            }
        }
        pause_for(context, Duration::from_millis(25))?;
    }
}

pub(super) fn loads() -> Vec<Load> {
    let sql = |first: &str, second: &str| {
        format!(
            "WITH SESSION novarocks_pipeline_dop = 1 SELECT row_no AS k, rpad('x',64,chr(1)) AS payload FROM {first}.ns.input UNION ALL (SELECT row_no+{KEYS}, rpad('x',64,chr(1)) FROM {second}.ns.input LIMIT 262145) UNION ALL (SELECT row_no+{}, rpad('x',64,chr(1)) FROM memory_c.ns.input LIMIT 262145)",
            2 * KEYS
        )
    };
    vec![
        Load {
            name: "drain",
            queries: vec![
                Query {
                    sql: sql(CATALOGS[0], CATALOGS[1]),
                    expected: vec![],
                    union_rows: true,
                },
                Query {
                    sql: "WITH SESSION novarocks_pipeline_dop = 1 SELECT sum(strpos(rpad(CAST(row_no AS VARCHAR),64,'x'),CAST(row_no AS VARCHAR))) FROM memory_a.ns.input".into(),
                    expected: vec![KEYS],
                    union_rows: false,
                },
                Query::groups(KEYS),
            ],
        },
        Load {
            name: "correction",
            queries: vec![Query {
                sql: sql(CATALOGS[1], CATALOGS[0]),
                expected: vec![],
                union_rows: true,
            }],
        },
    ]
}
pub(super) fn check_rows(result: &StatementResult) -> Result<()> {
    let count = KEYS * 3;
    let width = 64;
    let payload = TrinoValue::Text(format!("x{}", "\u{1}".repeat(width - 1)));
    let mut seen = vec![false; count as usize];
    ensure!(
        result.is_result_set() && result.pages > 1 && result.rows.len() == seen.len(),
        "wrong row count"
    );
    for row in &result.rows {
        let [TrinoValue::Integer(key), value] = row.as_slice() else {
            anyhow::bail!("wrong row type")
        };
        ensure!((1..=count).contains(key) && *value == payload, "wrong row");
        ensure!(
            !std::mem::replace(&mut seen[(*key - 1) as usize], true),
            "duplicate key"
        );
    }
    Ok(())
}

// Use the first registration for a still-outstanding request. A wake can
// lead back to the same park and is not itself the end of that request.
pub(super) fn live_park<'a>(
    events: &'a [Value],
    process: &str,
    id: &Value,
) -> Result<Option<&'a Value>> {
    let high = id[0].to_string();
    let low = id[1].to_string();
    let Some(park) = events.iter().rev().find(|row| {
        row["event"] == "growth_park"
            && row["parks"] == "1"
            && row["process"] == process
            && row["attempt"] == "1"
            && row["query_high"] == high
            && row["query_low"] == low
            && !events.iter().any(|end| ends_growth(row, end))
    }) else {
        return Ok(None);
    };
    for key in ["stage", "task", "operator", "growth_id", "at_ns"] {
        num(park, key)?;
    }
    ensure!(
        num(park, "remaining_bytes")? > 0
            && num(park, "step_growth")? > 0
            && park["task_restricted"] == "true"
            && num(park, "registration_q")? >= num(park, "registration_e")?,
        "invalid growth registration {park}"
    );
    Ok(Some(park))
}

fn same_stream(row: &Value, stream: &Value) -> bool {
    [
        "execution_id",
        "source_task_key",
        "sender_ordinal",
        "destination_task_key",
        "destination_stage",
        "destination_task",
        "node_id",
    ]
    .iter()
    .all(|key| !stream[*key].is_null() && row[*key] == stream[*key])
}

// The pool can be full even when unrelated work supplied the pressure.
// Check signed balances on the independent Control reading before advancing
// the aggregate. The holder's own events then bracket the actual refund.
pub(super) fn check_balances(node: &Value, ids: &[QueryId; 3]) -> Result<()> {
    let balances = node["balances"]
        .as_array()
        .context("missing drain balances")?;
    for (id, units) in ids.iter().zip([2, 8, 3]) {
        let actual = balances
            .iter()
            .find(|row| row[0] == id.high() && row[1] == id.low())
            .and_then(|row| row[2].as_i64())
            .with_context(|| format!("missing drain balance for {id:?}"))?;
        ensure!(
            i128::from(actual).abs_diff(i128::from(units * UNIT_BYTES)) <= u128::from(UNIT_BYTES),
            "drain balance outside the declared range for {id:?}: {actual}"
        );
    }
    check_pressure(node, "accounted")
}

fn check_pressure(row: &Value, key: &str) -> Result<()> {
    ensure!(
        num(row, key)?.abs_diff(13 * UNIT_BYTES) <= UNIT_BYTES,
        "drain work exceeded the declared pressure range: {row}"
    );
    Ok(())
}

pub(super) fn check_refund(withdrawal: &Value, released: &Value) -> Result<()> {
    check_pressure(withdrawal, "q")?;
    ensure!(
        num(released, "at_ns")? >= num(withdrawal, "at_ns")?
            && num(released, "q")? <= 6 * UNIT_BYTES
            && num(released, "e")? > 6 * UNIT_BYTES,
        "missing recovery margin after holder refund: {released}"
    );
    Ok(())
}

pub(super) fn verify(h: &History) -> Result<()> {
    for i in 0..3 {
        h.success(i)?;
    }
    ensure!(
        h.decisions.iter().all(|r| r["requests"] == json!([])),
        "coordinator intervened"
    );
    let point = |name: &str| {
        h.timeline
            .iter()
            .find(|row| row["event"] == name)
            .with_context(|| format!("missing {name}"))
    };
    let stream = &point("dispatch")?["stream"];
    let process = h.cycles[0]["process"]
        .as_str()
        .context("missing receiver")?;
    let execution = &h.clients[0]["terminal"]["execution_id"];
    ensure!(
        stream["execution_id"] == *execution
            && stream["destination"] == process
            && stream["source"] != process
            && num(point("paused")?, "rows")? > 0,
        "wrong reader or gather"
    );
    let resume = point("resume")?;
    let (before, after) = h
        .events
        .split_at_checked(num(resume, "observed")? as usize)
        .context("truncated event history")?;
    let park = live_park(before, process, h.id(2))?.context("no outstanding growth at release")?;
    ensure!(*park == resume["park"], "growth selection changed");
    let (start, end, allowed) = h.window(park)?;
    ensure!(allowed, "selected growth was abandoned");
    ensure!(
        !before.iter().any(|r| same_stream(r, stream)
            && (r["event"] == EXCHANGE_CREDIT_ADVANCED || r["event"] == EXCHANGE_UNIT_APPLIED)),
        "held stream already progressed"
    );

    let holder = &h.clients[1];
    let by_holder = |event: &&Value| {
        event["marker"] == novarocks_observation_markers::TASK_MEMORY_HOLD
            && event["process"] == process
            && event["token"] == holder["token"]
            && !holder["token"].is_null()
            && event["execution_id"] == holder["terminal"]["execution_id"]
    };
    let reserved = h
        .events
        .iter()
        .filter(by_holder)
        .find(|r| r["phase"] == "reserved")
        .context("missing independent holder reservation")?;
    let withdrawal = h
        .events
        .iter()
        .filter(by_holder)
        .find(|r| r["phase"] == "withdrawing")
        .context("missing independent holder withdrawal")?;
    let released = h
        .events
        .iter()
        .filter(by_holder)
        .find(|r| r["phase"] == "released")
        .context("missing actual holder release")?;
    check_refund(withdrawal, released)?;
    let release = num(withdrawal, "at_ns")?;
    ensure!(
        num(reserved, "at_ns")? <= start && start < release && release <= end,
        "holder was not released during the original wait"
    );
    for event in [reserved, withdrawal] {
        ensure!(
            num(event, "bytes")? == 8 * UNIT_BYTES
                && num(event, "query_growth")? >= 8 * UNIT_BYTES
                && num(event, "e")? > 6 * UNIT_BYTES,
            "holder lost its reservation or the recovery margin: {event}"
        );
    }
    ensure!(
        progress(after, stream, process, start, release)?,
        "missing original grant, receipt or Root acknowledgement before withdrawal in {park}"
    );
    Ok(())
}

// This is a fixture input, not an IPC size guarantee. The actual selection
// must independently fit both this competing budget and the original window.
fn check_window(open: &Value, head: u64) -> Result<u64> {
    let senders = num(open, "sender_count")?;
    ensure!(
        (1..=3).contains(&senders) && head > 0 && head <= budget::WINDOW / 3,
        "invalid drain roster or head extent: {open}"
    );
    let competing = (senders - 1) * (budget::WINDOW / 3);
    let budget = num(open, "granted_before")?
        .checked_add(num(open, "queued_before")?)
        .and_then(|n| n.checked_add(competing))
        .context("competing demand overflow")?;
    let required = budget
        .checked_add(head)
        .context("receive window budget overflow")?;
    ensure!(
        num(open, "window_bytes")? >= required,
        "drain receiver cannot admit first Unit under competing demand: {open}"
    );
    Ok(budget)
}

fn check_grant(open: &Value, grant: &Value, bytes: u64) -> Result<()> {
    // The held stream begins at offset zero. All occupancy before selecting
    // its first Unit belongs to other senders. The consumer may release
    // space while the receiver prepares the grant outside its lock.
    let budget = check_window(open, bytes)?;
    let occupied = num(grant, "granted_before")?
        .checked_add(num(grant, "queued_before")?)
        .context("window occupancy overflow")?;
    let selected = num(grant, "selected_occupancy")?;
    let window = num(grant, "window_bytes")?;
    ensure!(
        window == num(open, "window_bytes")?
            && occupied <= selected
            && selected <= budget
            && selected.checked_add(bytes).is_some_and(|n| n <= window),
        "first grant exceeded the declared receive budget: open={open} grant={grant}"
    );
    Ok(())
}

pub(super) fn progress(
    after: &[Value],
    stream: &Value,
    process: &str,
    start: u64,
    end: u64,
) -> Result<bool> {
    let execution = &stream["execution_id"];
    let sequence = num(stream, "head_sequence")?;
    let offset = num(stream, "head_offset")?;
    let bytes = num(stream, "head_bytes")?;
    let through = offset.checked_add(bytes).context("wire extent overflow")?;
    ensure!(
        bytes > 0 && sequence == 1 && offset == 0,
        "invalid first head"
    );
    let events = after
        .iter()
        .filter(|row| {
            row["execution_id"] == *execution
                && num(row, "at_ns").is_ok_and(|t| start < t && t < end)
        })
        .collect::<Vec<_>>();
    let Some(grant) = events.iter().find(|grant| {
        grant["event"] == EXCHANGE_CREDIT_ADVANCED
            && same_stream(grant, stream)
            && num(grant, "previous_credit_end_offset").ok() == Some(offset)
    }) else {
        return Ok(false);
    };
    ensure!(
        ["head_sequence", "head_offset", "head_bytes"]
            .iter()
            .all(|key| grant[*key] == stream[*key])
            && num(grant, "credit_end_offset")? >= through,
        "first grant did not cover the original Unit: {grant}"
    );
    check_grant(&stream["receiver_open"], grant, bytes)?;
    let granted_at = num(grant, "at_ns")?;
    let has_unit = events.iter().any(|unit| {
        unit["event"] == EXCHANGE_UNIT_APPLIED
            && same_stream(unit, stream)
            && num(unit, "sequence").ok() == Some(sequence)
            && num(unit, "start_offset").ok() == Some(offset)
            && num(unit, "wire_bytes").ok() == Some(bytes)
            && num(unit, "at_ns").is_ok_and(|at| at >= granted_at)
    });
    // Root emits one acknowledgement marker per retired payload. The
    // acknowledgement need not retire the newly published payload.
    let same_original = |row: &&Value| {
        row["token"] == stream["token"]
            && row["execution_id"] == *execution
            && row["process"] == process
            && row["marker"] == novarocks_observation_markers::TASK_MEMORY_HOLD
    };
    let Some(advance) = after
        .iter()
        .filter(same_original)
        .find(|r| r["phase"] == "advanced")
    else {
        return Ok(false);
    };
    let at = num(advance, "at_ns")?;
    ensure!(
        start < at
            && at < end
            && advance["restricted"] == "true"
            && num(advance, "q")? >= num(advance, "e")?
            && num(advance, "bytes")? == 2 * UNIT_BYTES,
        "original Root did not advance under restriction"
    );
    let root = events.iter().any(|publish| {
        publish["marker"] == ROOT_QUEUE_PROGRESS
            && (publish["event"] == "published" || publish["event"] == "extended")
            && publish["backend"] == process
            && after.iter().filter(same_original).any(|r| {
                r["phase"] == "published"
                    && r["point"] == advance["point"]
                    && r["stage"] == advance["stage"]
                    && r["task"] == advance["task"]
                    && r["operator"] == advance["operator"]
                    && num(r, "at_ns").is_ok_and(|t| at <= t && t < end)
                    && ["stage", "task", "sequence", "at_ns"]
                        .iter()
                        .all(|k| publish[*k] == r[*k])
            })
            && events.iter().any(|ack| {
                ack["marker"] == ROOT_QUEUE_PROGRESS
                    && (ack["event"] == "ack_only" || ack["event"] == "fetch_ack")
                    && ["task", "stage", "backend"]
                        .iter()
                        .all(|k| !ack[*k].is_null() && ack[*k] == publish[*k])
                    && num(ack, "at_ns").ok() >= num(publish, "at_ns").ok()
                    && num(ack, "sequence").is_ok_and(|seq| {
                        seq > 0
                            && num(ack, "accepted_consumed").is_ok_and(|a| {
                                a >= seq
                                    && num(publish, "accepted_consumed").is_ok_and(|old| a > old)
                            })
                    })
            })
    });
    Ok(has_unit && root)
}

pub(super) fn correction(h: &History) -> Result<()> {
    for i in 0..h.clients.len() {
        h.success(i)?;
    }
    let mut baseline = false;
    let mut reduced = false;
    let mut recovered = false;
    for cycle in &h.cycles {
        ensure!(cycle["purge"] == "none", "reclamation during drain");
        let target = num(cycle, "target")?;
        baseline |= target == num(cycle, "b")?;
        reduced |= baseline && target < num(cycle, "b")?;
        recovered |= reduced && cycle["capacity"] == cycle["b"];
    }
    ensure!(
        recovered,
        "outside usage did not cross and return below headroom"
    );
    Ok(())
}

#[cfg(test)]
#[path = "pool_drain/tests.rs"]
mod tests;
