// SPDX-License-Identifier: Apache-2.0
//! Progress must occur on an original stream and Root queue inside the
//! same growth wait. Successful paging or a replay alone proves neither.
use super::{probe::*, *};
use novarocks_observation_markers::{
    EXCHANGE_CREDIT_ADVANCED, EXCHANGE_GRANT_ONLY_PROBE, EXCHANGE_UNIT_APPLIED,
    ROOT_QUEUE_PROGRESS, TASK_PREPARED_DOP,
};

pub(super) fn declaration() -> ScenarioDeclaration {
    let mut d = ScenarioDeclaration::member(file!());
    d.owned_inputs.extend(
        ScenarioDeclaration::container(crate::scenarios::rpc_ingress::receive::INPUT).owned_inputs,
    );
    d
}
pub(super) const LAYOUT: Layout = Layout(400, 300, 60);
// Observed idle usage on the second Worker spans 55-69 MiB. A real
// incomplete request keeps a separate 32 MiB outside the query pool.
// Leave space for idle variation on both sides of the transition.
pub(super) const CORRECTION: Layout = Layout(512, 76, 256);

pub(super) fn correction_load(
    context: &mut ScenarioContext,
    worker: novarocks_cluster_types::WorkerProcessId,
) -> Result<(
    crate::scenarios::rpc::RawUnaryConnection,
    crate::scenarios::rpc::PartialUnary,
)> {
    use crate::scenarios::{
        rpc::RawUnaryConnection,
        rpc_ingress::{ORDINARY_PATH, pad_ordinary},
        task_creation::RawBackendSession,
    };
    let session = RawBackendSession::connect(context, 1, None, Some(worker))?;
    let request = pad_ordinary(
        session
            .creation_header
            .context("missing correction header")?,
        32 * 1024 * 1024,
    )?;
    let connection = RawUnaryConnection::connect_until(&session.connector, context.deadline())?;
    let prefix = connection.client().send_prefix(
        ORDINARY_PATH,
        &session.authorization,
        request,
        None,
        None,
        context.deadline(),
    )?;
    Ok((connection, prefix))
}
const KEYS: i64 = 262144;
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
                .find(|r| r["event"] == "dispatch_parked")
            {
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
                row["token"] = json!(token);
                return Ok(row);
            }
        }
        pause_for(context, Duration::from_millis(25))?;
    }
}

pub(super) fn loads() -> Vec<Load> {
    // At 24 and 25 MiB the initial Root refunds can end the growth wait
    // before the remote Unit arrives. Hold 26 MiB across the directory resize.
    let held_rows = 52;
    // JSON writes each padding character in six bytes, so one batch spans
    // several Root segments. The Root then still holds accepted rows when the
    // pool restricts its next input, and must keep publishing them.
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
                    pause: true,
                    offset_ms: 0,
                },
                Query {
                    sql: format!(
                        "WITH SESSION novarocks_pipeline_dop = 1 SELECT sum(strpos(rpad('x',width / 2,'x'),IF(sleep(delay_s),'x','y'))) FROM memory_a.ns.input WHERE row_no <= {held_rows}"
                    ),
                    expected: vec![held_rows],
                    pause: false,
                    offset_ms: 0,
                },
                // Cross the 114688-entry hash directory boundary but stop
                // before the class vector doubles at 131072. A second 8 MiB
                // reservation can keep the pool full until FE arbitration.
                Query::groups(122_880, 0, 0),
            ],
        },
        Load {
            name: "correction",
            queries: vec![Query {
                sql: sql(CATALOGS[1], CATALOGS[0]),
                expected: vec![],
                pause: true,
                offset_ms: 0,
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
            && !events.iter().any(|end| {
                end["growth_id"] == row["growth_id"]
                    && (end["event"] == "growth_allowed" || end["event"] == "growth_abandoned")
            })
    }) else {
        return Ok(None);
    };
    for key in ["stage", "task", "operator", "growth_id", "at_ns"] {
        num(park, key)?;
    }
    ensure!(
        num(park, "remaining_bytes")? > 0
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

    let events = after
        .iter()
        .filter(|row| {
            row["execution_id"] == *execution
                && num(row, "at_ns").is_ok_and(|t| start < t && t < end)
        })
        .collect::<Vec<_>>();
    let has_unit = events.iter().any(|grant| {
        grant["event"] == EXCHANGE_CREDIT_ADVANCED
            && same_stream(grant, stream)
            && num(grant, "previous_credit_end_offset").is_ok()
            && num(grant, "credit_end_offset").ok() > num(grant, "previous_credit_end_offset").ok()
            && events.iter().any(|unit| {
                unit["event"] == EXCHANGE_UNIT_APPLIED
                    && same_stream(unit, stream)
                    && num(unit, "wire_bytes").is_ok_and(|n| n > 0)
            })
    });
    // Root emits one acknowledgement marker per retired payload. The
    // acknowledgement need not retire the newly published payload.
    let root = events.iter().any(|publish| {
        publish["marker"] == ROOT_QUEUE_PROGRESS
            && (publish["event"] == "published" || publish["event"] == "extended")
            && publish["backend"] == process
            && events.iter().any(|ack| {
                ack["marker"] == ROOT_QUEUE_PROGRESS
                    && (ack["event"] == "ack_only" || ack["event"] == "fetch_ack")
                    && ["task", "stage", "backend"]
                        .iter()
                        .all(|k| !ack[*k].is_null() && ack[*k] == publish[*k])
                    && num(ack, "sequence").is_ok_and(|seq| {
                        seq > 0
                            && num(ack, "accepted_consumed").is_ok_and(|a| {
                                a >= seq
                                    && num(publish, "accepted_consumed").is_ok_and(|old| a > old)
                            })
                    })
            })
    });
    ensure!(
        has_unit && root,
        "missing drain progress in selected growth {park}: stream={has_unit} root={root}"
    );
    Ok(())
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
mod tests {
    use super::*;

    fn example() -> History {
        let stream = json!({"execution_id":"1:2:1","source":"c","destination":"a",
            "source_task_key":"src","destination_task_key":"dst","sender_ordinal":"0",
            "destination_stage":"1","destination_task":"1","node_id":"0"});
        let park = json!({"event":"growth_park","process":"a","query_high":"1","query_low":"4",
            "attempt":"1","stage":"3","task":"3","operator":"2","growth_id":"7","at_ns":"10",
            "parks":"1","registration_q":"101","registration_e":"100","remaining_bytes":"8"});
        let mut grant = stream.clone();
        grant["event"] = json!(EXCHANGE_CREDIT_ADVANCED);
        grant["previous_credit_end_offset"] = json!("0");
        grant["credit_end_offset"] = json!("12");
        grant["at_ns"] = json!("12");
        let mut applied = stream.clone();
        applied["event"] = json!(EXCHANGE_UNIT_APPLIED);
        applied["wire_bytes"] = json!("12");
        applied["at_ns"] = json!("14");
        let publish = json!({"marker":ROOT_QUEUE_PROGRESS,"event":"published","execution_id":"1:2:1",
            "backend":"a","stage":"1","task":"1","sequence":"2","accepted_consumed":"0","at_ns":"16"});
        let mut ack = publish.clone();
        ack["event"] = json!("fetch_ack");
        ack["accepted_consumed"] = json!("1");
        ack["sequence"] = json!("1");
        ack["at_ns"] = json!("18");
        let mut end = park.clone();
        end["event"] = json!("growth_allowed");
        end["at_ns"] = json!("20");
        History {
            clients: vec![
                json!({"terminal":{"execution_id":"1:2:1"}}),
                json!({}),
                json!({"id":[1,4]}),
            ],
            cycles: vec![json!({"process":"a"})],
            samples: vec![],
            decisions: vec![],
            conclusions: vec![],
            timeline: vec![
                json!({"event":"dispatch","stream":stream}),
                json!({"event":"paused","rows":1}),
                json!({"event":"resume","observed":1,"park":park}),
            ],
            events: vec![park, grant, applied, publish, ack, end],
        }
    }

    #[test]
    fn drain_arms_only_the_remote_branch_of_the_main_read() {
        let specs = Probe::Drain.statements();
        assert_eq!(specs[0].faults, [(SOURCE, HOLD)]);
        assert_eq!(specs.iter().filter(|s| !s.faults.is_empty()).count(), 2);
        assert_eq!(specs[4].faults, [(SOURCE, HOLD)]);
        assert_eq!(specs[0].sql, specs[4].sql);
        let dispatch =
            json!({"source":"c","source_stage":"2","source_task":"6","execution_id":"1:2:1"});
        let log = format!(
            "{TASK_PREPARED_DOP} execution_id=1:2:1 stage=2 task=6 backend=c task_key=1:f000000000000001"
        );
        assert_eq!(
            task_key(&log, &dispatch, "source").unwrap(),
            "00000000-0000-0001-f000-000000000001"
        );
        assert!(task_key(&log.replace("backend=c", "backend=b"), &dispatch, "source").is_err());
    }

    #[test]
    fn drain_uses_only_the_live_original_registration() {
        let mut h = example();
        verify(&h).unwrap();
        let mut again = h.events[0].clone();
        again["parks"] = json!("2");
        again["at_ns"] = json!("11");
        h.events.insert(1, again);
        h.timeline[2]["observed"] = json!(2);
        verify(&h).unwrap();
        // Rows added to an unread tail are new output as well.
        h.events[4]["event"] = json!("extended");
        verify(&h).unwrap();
        for event in ["growth_allowed", "growth_abandoned"] {
            h.events[6]["event"] = json!(event);
            assert!(live_park(&h.events, "a", h.id(2)).unwrap().is_none());
        }
        assert!(verify(&h).is_err());
    }

    #[test]
    fn drain_rejects_unrelated_or_incomplete_progress() {
        for (index, key, value) in [
            (1, "source_task_key", "other"),
            (1, "credit_end_offset", "0"),
            (2, "sender_ordinal", "1"),
            (2, "event", "duplicate"),
            (2, "at_ns", "20"),
            (3, "at_ns", "9"),
            (4, "task", "2"),
            (4, "accepted_consumed", "0"),
            (4, "sequence", "0"),
            (4, "at_ns", "21"),
        ] {
            let mut h = example();
            h.events[index][key] = json!(value);
            assert!(verify(&h).is_err(), "{index} {key}");
        }
        let mut h = example();
        let mut later = h.events[0].clone();
        later["growth_id"] = json!("8");
        h.events[5]["at_ns"] = json!("11");
        let mut allowed = h.events[5].clone();
        allowed["growth_id"] = json!("8");
        allowed["at_ns"] = json!("21");
        h.events.extend([later, allowed]);
        assert!(verify(&h).is_err());
    }
}
