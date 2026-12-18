// SPDX-License-Identifier: Apache-2.0
//! Progress must occur on an original stream and Root queue inside the
//! same growth wait. Successful paging or a replay alone proves neither.
use super::{probe::*, *};
use novarocks_observation_markers::{
    EXCHANGE_CREDIT_ADVANCED, EXCHANGE_UNIT_APPLIED, ROOT_QUEUE_PROGRESS,
};

pub(super) fn declaration() -> ScenarioDeclaration {
    ScenarioDeclaration::member(file!())
}
pub(super) const LAYOUT: Layout = Layout(400, 297, 60);
pub(super) const CORRECTION: Layout = Layout(512, 62, 256);
const KEYS: i64 = 262144;
pub(super) fn loads() -> Vec<Load> {
    let sql = |first: &str, second: &str| {
        format!(
            "WITH SESSION novarocks_pipeline_dop = 1 SELECT row_no AS k, rpad('x',64,'x') AS payload FROM {first}.ns.input UNION ALL (SELECT row_no+{KEYS}, rpad('x',64,'x') FROM {second}.ns.input LIMIT 262145) UNION ALL (SELECT row_no+{}, rpad('x',64,'x') FROM memory_c.ns.input LIMIT 262145)",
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
                Query::holder(512, 1, 0),
                Query::groups(145000, 0, 0),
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
    let payload = TrinoValue::Text("x".repeat(width));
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

pub(super) fn verify(h: &History) -> Result<()> {
    for i in 0..3 {
        h.success(i)?;
    }
    let execution = &h.clients[0]["terminal"]["execution_id"];
    ensure!(
        h.decisions.iter().all(|r| r["requests"] == json!([])),
        "coordinator intervened"
    );
    let resume = h
        .timeline
        .iter()
        .find(|v| v["event"] == "resume")
        .context("reader never resumed")?;
    let prior_events = num(resume, "observed")? as usize;
    let process = &h.cycles[0]["process"];
    let mut observed = false;
    for (start, end, resumed) in h.windows(2)? {
        if !resumed {
            continue;
        }
        let events = h
            .events
            .iter()
            .skip(prior_events)
            .filter(|row| {
                row["execution_id"] == *execution
                    && num(row, "at_ns").is_ok_and(|t| start < t && t < end)
            })
            .collect::<Vec<_>>();
        let stream = events.iter().any(|grant| {
            grant["event"] == EXCHANGE_CREDIT_ADVANCED
                && num(grant, "previous_credit_end_offset").is_ok()
                && num(grant, "credit_end_offset").ok()
                    > num(grant, "previous_credit_end_offset").ok()
                && events.iter().any(|unit| {
                    unit["event"] == EXCHANGE_UNIT_APPLIED
                        && [
                            "source_task_key",
                            "sender_ordinal",
                            "destination_task_key",
                            "destination_stage",
                            "destination_task",
                            "node_id",
                        ]
                        .iter()
                        .all(|key| !unit[*key].is_null() && unit[*key] == grant[*key])
                        && num(unit, "wire_bytes").is_ok_and(|n| n > 0)
                })
        });
        let root = events.iter().any(|publish| {
            publish["marker"] == ROOT_QUEUE_PROGRESS
                && publish["event"] == "published"
                && publish["backend"] == *process
                && events.iter().any(|ack| {
                    ack["marker"] == ROOT_QUEUE_PROGRESS
                        && (ack["event"] == "ack_only" || ack["event"] == "fetch_ack")
                        && ["task", "stage", "backend"]
                            .iter()
                            .all(|k| ack[*k] == publish[*k])
                        && num(ack, "sequence").is_ok_and(|seq| {
                            seq > 0
                                && num(ack, "accepted_consumed").is_ok_and(|a| {
                                    a >= seq
                                        && num(publish, "accepted_consumed")
                                            .is_ok_and(|old| a > old)
                                })
                        })
                })
        });
        if stream && root {
            observed = true;
            break;
        }
    }
    ensure!(
        observed,
        "no credit, Unit, Root publish and queue removal within a single aggregate wait"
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
