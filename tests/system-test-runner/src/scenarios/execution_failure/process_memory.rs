// SPDX-License-Identifier: Apache-2.0
//! Reconstruct each local protection decision from original eligible
//! attempts. FE arbitration alone cannot witness post-purge resident bytes.
use super::{probe::*, *};

#[path = "process_memory/protection.rs"]
mod protection;
#[cfg(test)]
#[path = "process_memory/tests.rs"]
mod tests;

pub(super) fn declaration() -> ScenarioDeclaration {
    let mut declaration = ScenarioDeclaration::container(file!());
    declaration
        .owned_inputs
        .extend(protection::declaration().owned_inputs);
    declaration
}
pub(super) const LAYOUT: Layout = Layout(410, 24, 340);
use novarocks_dev_controls::memory::{PagePlan, PageWindow};

/// The runner and its Workers share one host. The Worker still confirms this
/// against both its own page granularities and the linked size classes.
pub(super) fn host_page() -> u64 {
    // SAFETY: sysconf reads the fixed host page size and writes no memory.
    let bytes = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    u64::try_from(bytes).expect("the host reports its page size")
}

const MIN_SUBMISSION_NS: u64 = 500_000_000;

pub(super) fn page_window(
    plan: PagePlan,
    backend_index: usize,
    process_bytes: u64,
    requested: u64,
    other_bytes: u64,
) -> Result<PageWindow> {
    let page = host_page();
    window_of(
        page,
        plan,
        backend_index,
        process_bytes,
        requested,
        other_bytes,
    )
}

fn window_of(
    page: u64,
    plan: PagePlan,
    backend_index: usize,
    process_bytes: u64,
    requested: u64,
    other_bytes: u64,
) -> Result<PageWindow> {
    ensure!(
        requested > 0 && requested.is_multiple_of(page),
        "invalid physical page request"
    );
    let mut remaining = requested;
    let mut chunks = Vec::with_capacity(requested.count_ones() as usize);
    while remaining != 0 {
        let bit = 1u64 << remaining.trailing_zeros();
        chunks.push(bit);
        remaining -= bit;
    }
    // One page for the bounded descriptor array plus a page per extent
    // for allocator padding. The Worker confirms actual allocation sizes.
    let overhead = page * (1 + chunks.len() as u64);
    let budget_bytes = requested
        .checked_add(overhead)
        .context("physical page budget overflow")?;
    let total = budget_bytes
        .checked_add(other_bytes)
        .context("combined working set overflow")?;
    match plan {
        PagePlan::Correction => ensure!(
            10 * u128::from(total) < 9 * u128::from(process_bytes),
            "correction reaches the purge threshold"
        ),
        PagePlan::Overlap => ensure!(
            total < process_bytes
                && u128::from(requested)
                    == 9 * u128::from(process_bytes) / (10 * u128::from(page)) * u128::from(page),
            "invalid overlapping purge budget"
        ),
        _ => ensure!(
            requested
                == process_bytes
                    .div_ceil(page)
                    .checked_mul(page)
                    .context("process layout overflow")?,
            "wrong process page count"
        ),
    }
    Ok(PageWindow {
        plan,
        backend_index,
        directory: Default::default(),
        root: Default::default(),
        participants: Vec::new(),
        process_bytes,
        page_bytes: page,
        chunks,
        budget_bytes,
        other_bytes,
    })
}

// Each rpad result stays within the one MiB scalar limit. Different fill
// characters force independent wide columns in every accepted batch.
fn wide(two_columns: bool) -> Query {
    let extra = if two_columns {
        ", rpad(CAST(row_no AS VARCHAR), width, 'y')"
    } else {
        ""
    };
    Query {
        sql: format!(
            "WITH SESSION novarocks_pipeline_dop = 1 SELECT row_no, rpad(CAST(row_no AS VARCHAR), width, 'x'){extra} FROM memory_a.ns.input"
        ),
        expected: vec![ROWS, if two_columns { 2 } else { 1 }],
        union_rows: false,
    }
}

fn active_queries() -> Vec<Query> {
    vec![wide(true), wide(false)]
}

fn retained_queries() -> Vec<Query> {
    let mut queries = active_queries();
    queries.push(Query {
        sql: "WITH SESSION novarocks_pipeline_dop = 1 SELECT rpad(chr(1),width,chr(1)) FROM memory_a.ns.input WHERE row_no=1".into(),
        expected: vec![1],
        union_rows: false,
    });
    queries
}

pub(super) fn loads() -> Vec<Load> {
    vec![
        Load {
            name: "normal",
            queries: active_queries(),
        },
        Load {
            name: "slow",
            queries: retained_queries(),
        },
        Load {
            name: "competition",
            queries: active_queries(),
        },
    ]
}

pub(super) fn escalation() -> Load {
    Load {
        name: "rising",
        queries: retained_queries(),
    }
}

pub(super) fn check_rows(query: &Query, data: &StatementResult) -> Result<()> {
    ensure!(data.is_result_set(), "missing process memory result");
    if query.expected == [1] {
        ensure!(
            matches!(data.columns.as_slice(),[payload] if payload.type_signature.raw_type=="varchar"),
            "wrong escaped Root column"
        );
        let [row] = data.rows.as_slice() else {
            anyhow::bail!("expected one escaped row")
        };
        ensure!(
            matches!(row.as_slice(),[TrinoValue::Text(payload)] if payload.len()==MIB as usize && payload.bytes().all(|c|c==1)),
            "wrong escaped Root data"
        );
        return Ok(());
    }
    let &[rows, fields] = query.expected.as_slice() else {
        anyhow::bail!("missing wide row expectation")
    };
    ensure!(
        rows == ROWS && data.rows.len() == ROWS as usize,
        "missing materialized rows"
    );
    ensure!(
        matches!(fields, 1 | 2)
            && data.columns.len() == fields as usize + 1
            && data.columns[0].type_signature.raw_type == "bigint"
            && data.columns[1..]
                .iter()
                .all(|field| field.type_signature.raw_type == "varchar"),
        "wrong wide row columns"
    );
    let mut seen = [false; ROWS as usize];
    let mut bytes = 0;
    for row in &data.rows {
        let [TrinoValue::Integer(key), payloads @ ..] = row.as_slice() else {
            anyhow::bail!("wrong wide row type")
        };
        ensure!(
            payloads.len() == fields as usize
                && (1..=ROWS).contains(key)
                && !std::mem::replace(&mut seen[*key as usize - 1], true),
            "invalid wide row shape or key"
        );
        let prefix = key.to_string();
        for (value, &fill) in payloads.iter().zip(b"xy") {
            let TrinoValue::Text(payload) = value else {
                anyhow::bail!("wide payload has wrong type")
            };
            ensure!(
                payload.len() == MIB as usize
                    && payload
                        .strip_prefix(prefix.as_str())
                        .is_some_and(|suffix| suffix.bytes().all(|c| c == fill)),
                "wrong materialized payload for key {key}"
            );
            bytes += payload.len() as i64;
        }
    }
    ensure!(
        bytes == fields * ROWS * MIB as i64,
        "wrong total payload length"
    );
    Ok(())
}

fn size(bytes: u64) -> String {
    if bytes.is_multiple_of(MIB) {
        return format!("{}MB", bytes / MIB);
    }
    let n = (100 * bytes + MIB / 2) / MIB;
    format!("{}.{:02}MB", n / 100, n % 100)
}

pub(super) fn verify(h: &History, name: &str) -> Result<()> {
    let plan = match name {
        "normal" => PagePlan::Normal,
        "slow" => PagePlan::SlowExit,
        "competition" => PagePlan::Competition,
        "rising" => PagePlan::Escalation,
        _ => anyhow::bail!("unknown process pressure fixture"),
    };
    let slow = matches!(plan, PagePlan::SlowExit | PagePlan::Escalation);
    ensure!(
        h.clients.len() == if slow { 3 } else { 2 },
        "wrong participant count"
    );
    let action = &h
        .timeline
        .iter()
        .find(|row| row["event"] == "pages")
        .context("missing page action")?["result"];
    ensure!(
        action["error"].is_null()
            && action["plan"] == json!(plan)
            && action["process"] == h.cycles.first().context("missing Worker cycles")?["process"],
        "wrong or unsuccessful Worker page action: {action}"
    );
    protection::initial(h, action)?;
    let allocation = &action["allocation"];
    let p = num(&h.cycles[0], "p")?;
    let window = page_window(plan, 0, p, p, 0)?;
    let chunks = allocation["chunks"]
        .as_array()
        .context("missing allocation list")?;
    ensure!(
        allocation["page_bytes"] == window.page_bytes
            && allocation["x"] == p
            && allocation["y"] == p
            && allocation["m"] == window.budget_bytes - p
            && chunks.len() == window.chunks.len(),
        "wrong live page allocation"
    );
    for (chunk, bytes) in chunks.iter().zip(&window.chunks) {
        ensure!(
            chunk["inner"] == *bytes
                && chunk["usable"] == *bytes
                && num(chunk, "request")? < *bytes,
            "wrong installed allocator class"
        );
    }
    let competition = plan == PagePlan::Competition;
    let issued = protection::submissions(h, competition)?;
    let seen = action["submissions"]
        .as_array()
        .context("missing page submission report")?;
    let ready = num(action, "ready_ns")?;
    let released = num(action, "released_ns")?;
    ensure!(
        num(action, "started_ns")? <= ready && ready <= released && seen.len() <= issued.len(),
        "invalid page lifetime"
    );
    for (raw, observed) in seen.iter().zip(&issued) {
        ensure!(
            raw["index"] == observed.index
                && raw["at_ns"] == observed.at
                && (ready..=released).contains(&observed.at),
            "page lifetime missed original protection"
        );
    }
    ensure!(
        issued.first().is_none_or(|first| first.at >= ready),
        "protection preceded the completed page action"
    );
    if competition {
        ensure!(seen.len() <= 1, "competition held pages after submission");
        competition_requests(h)?;
        ensure!(
            !issued.is_empty() || h.clients.iter().any(|c| c["error"]["errorCode"] == 131076),
            "no natural pressure decision"
        );
    } else {
        ensure!(
            seen.len() == if slow { 2 } else { 1 },
            "page action missed a required submission"
        );
        ensure!(issued[0].index == 0, "wrong first holder");
        ensure!(
            slow || issued.len() == 1,
            "unexpected additional submission"
        );
        ensure!(
            !h.decisions.is_empty() && h.decisions.iter().all(|r| r["requests"] == json!([])),
            "FE intervened"
        );
        if slow {
            protection::retained(h, action, issued[0].at, issued[1].at)?;
            ensure!(
                num(action, "backings_released_ns")? >= released,
                "Root released before pages drained"
            );
            if plan == PagePlan::Escalation {
                let bounds = &action["advance_bounds_ns"];
                let sent = bounds[0].as_u64().context("missing third Root permit")?;
                let acknowledged = bounds[1]
                    .as_u64()
                    .context("missing third Root permit end")?;
                ensure!(
                    issued[0].at <= sent && sent <= acknowledged && acknowledged <= released,
                    "third Root did not advance from the first submission"
                );
            } else {
                ensure!(
                    action["advance_bounds_ns"].is_null(),
                    "slow exit advanced the third Root"
                );
            }
            protection::continuous(&h.cycles[issued[0].cycle..=issued[1].cycle], h.id(0))?;
        }
    }
    for index in 0..h.clients.len() {
        if competition && h.clients[index]["error"]["errorCode"] == 131076 {
            let cause=h.failure(index,131076,"CLUSTER_OUT_OF_MEMORY",
                "Query killed because the cluster is out of memory. Please try again in a few minutes.","pressure")?;
            ensure!(
                h.decisions
                    .iter()
                    .any(
                        |row| row["requests"].as_array().is_some_and(|requests| requests
                            .iter()
                            .any(|r| r["id"] == *h.id(index)
                                && r["generation"] == cause["generation"]
                                && r["result"] == "requested"))
                    ),
                "missing accepted FE request"
            );
        } else if let Some(issue) = issued.iter().find(|issue| issue.index == index) {
            issue.verify_failure(h)?;
        } else {
            h.success(index)?;
        }
        ensure!(
            h.balance(
                h.samples.last().context("missing final Worker balances")?,
                index,
                0
            )? == 0,
            "original balance did not drain"
        );
    }
    Ok(())
}

// Reconstruct the actual FE version. A surviving query can be the only
// remaining candidate once the Worker has already stopped the first holder.
fn competition_requests(h: &History) -> Result<()> {
    let mut sampled = false;
    for round in &h.decisions {
        let requests = round["requests"]
            .as_array()
            .context("missing natural request log")?;
        let nodes = round["nodes"]
            .as_array()
            .context("missing natural reports")?;
        sampled |= nodes
            .iter()
            .any(|n| n["process"] == h.cycles[0]["process"] && n["fresh"] == true);
        if round["pressure"]["skip_reason"] == "waiting" {
            ensure!(
                round["previous"].is_object() && requests.is_empty(),
                "invalid pending pressure target"
            );
            continue;
        }
        ensure!(
            round["policy"] == "TotalReservationOnBlockedNodes"
                && round["pressure"]["coverage"] == "complete",
            "unknown competition policy or incomplete coverage"
        );
        let mut best = None;
        let mut triggered = false;
        for candidate in round["pressure"]["candidates"]
            .as_array()
            .context("missing pressure candidates")?
        {
            let index = (0..h.clients.len())
                .find(|&i| candidate["id"] == *h.id(i))
                .context("unknown FE candidate")?;
            let mut blocked = 0u128;
            let mut trigger = false;
            for (i, node) in nodes.iter().enumerate() {
                if node["usable"] == true && report_full(node, u64::MAX)? {
                    let q = h.balance(round, index, i)?.max(0) as u128;
                    blocked += q;
                    trigger |= q > 0 && node["fresh"] == true;
                }
            }
            ensure!(
                candidate["blocked"] == blocked.to_string() && candidate["trigger"] == trigger,
                "incorrect FE score"
            );
            triggered |= trigger;
            let rank = (blocked, std::cmp::Reverse(protection::id(h.id(index))?));
            if best.is_none_or(|(previous, _)| rank > previous) {
                best = Some((rank, candidate));
            }
        }
        if !triggered {
            ensure!(
                requests.is_empty() && round["decision"] == "no_trigger",
                "FE requested without fresh pressure"
            );
            continue;
        }
        let winner = best.context("missing FE winner")?.1;
        let [request] = requests.as_slice() else {
            anyhow::bail!("missing or repeated FE request")
        };
        ensure!(
            request["reason"] == "pressure"
                && request["stage"] == "pressure"
                && request["id"] == winner["id"]
                && request["generation"] == winner["generation"]
                && matches!(
                    request["result"].as_str(),
                    Some("requested" | "sealed" | "withdrawn" | "already_requested")
                ),
            "invalid natural FE request"
        );
    }
    ensure!(sampled, "no natural FE sample of the original Worker");
    Ok(())
}

// Only use Worker clock values. A new positive candidate observation
// bounds retention from below. The first sample with just the residual
// gives a conservative upper bound for these isolated, drained clients.
pub(super) fn intervals(h: &History) -> Value {
    let mut releases = Vec::new();
    let mut pressure = Vec::new();
    let mut previous = None;
    let mut active = None;
    let mut peak = None;
    for (i, cycle) in h.cycles.iter().enumerate() {
        let j = cycle["after"]["j"].as_u64();
        peak = peak.max(j);
        let at = cycle["at_ns"].as_u64();
        let end = cycle["end_ns"].as_u64();
        if j.is_some() && j >= cycle["p"].as_u64() {
            let interval = active.get_or_insert((previous, end, at));
            interval.2 = at;
        } else if let Some((before, first, last)) = active.take() {
            pressure.push(json!({"start_ns":[before,first],"end_ns":[last,end]}));
        }
        previous = at;
        let report = &cycle["protection"];
        let Some(start) = report["submission"]["at_ns"].as_u64() else {
            continue;
        };
        let id = &report["selected"]["query"];
        let mut last = start;
        let mut upper = None;
        for c in &h.cycles[i + 1..] {
            if c["protection"]["candidates"]
                .as_array()
                .is_some_and(|candidates| candidates.iter().any(|v| v["query"] == *id))
            {
                last = c["at_ns"].as_u64().unwrap_or(last);
            }
            if c["before"]["q"] == c["before"]["residual"] {
                upper = c["end_ns"].as_u64().and_then(|v| v.checked_sub(start));
                break;
            }
        }
        releases.push(json!({"query":id,"issued_ns":start,"release_delay_ns":[last.saturating_sub(start),upper]}));
    }
    if let Some((before, first, last)) = active {
        pressure.push(json!({"start_ns":[before,first],"end_ns":[last,null]}));
    }
    json!({"submissions":releases.len(),"additional":releases.len().saturating_sub(1),
        "releases":releases,"post_purge_peak":peak,"observed_pressure":pressure})
}

// Called only after the ordinary protection and lifetime checks. Never
// substitute a later submission or a later allocator epoch for the second.
pub(super) fn rise(h: &History) -> Result<bool> {
    let action = &h
        .timeline
        .iter()
        .find(|e| e["event"] == "pages")
        .context("missing page action")?["result"];
    let issued = protection::submissions(h, false)?;
    let [first, second, ..] = issued.as_slice() else {
        anyhow::bail!("missing protection submissions")
    };
    let first_cycle = &h.cycles[first.cycle];
    let second_cycle = &h.cycles[second.cycle];
    let sample = second_cycle["sample_bounds_ns"][1][0]
        .as_u64()
        .context("missing second sample start")?;
    let token = &action["participants"][2];
    let event = |phase: &str| {
        h.events.iter().find(|e| {
            e["token"] == *token
                && e["phase"] == phase
                && e["process"] == action["process"]
                && (phase == "advanced" || e["backing"] == "segment")
        })
    };
    let advance = event("advanced").context("missing third Root advance evidence")?;
    let started = num(advance, "at_ns")?;
    ensure!(
        started
            >= action["advance_bounds_ns"][0]
                .as_u64()
                .context("missing third Root permit")?
            && started >= first.at,
        "third Root advanced before permission"
    );
    let Some(held) = event("retained") else {
        ensure!(event("relinquished").is_none(), "unmatched segment release");
        ensure!(
            started >= sample,
            "missing segment evidence for an early Root advance"
        );
        return Ok(false);
    };
    let release = event("relinquished").context("missing segment release")?;
    let finish = num(held, "at_ns")?;
    let live_until = num(release, "at_ns")?;
    ensure!(
        started <= finish
            && finish <= live_until
            && second.at <= live_until
            && live_until <= num(action, "backings_released_ns")?,
        "segment lifetime does not cover second selection"
    );
    ensure!(
        num(held, "backing_bytes")? > 0 && held["backing_bytes"] == release["backing_bytes"],
        "missing independent live segment"
    );
    let baseline = &action["initial"][2];
    let initial = num(baseline, "q")?
        .checked_sub(num(baseline, "f")?)
        .context("negative initial materialization")?;
    let actual = num(held, "query_bytes")?
        .checked_sub(num(held, "query_growth")?)
        .context("negative retained materialization")?;
    let j1 = num(&first_cycle["after"], "j")?;
    let j2 = num(&second_cycle["after"], "j")?;
    ensure!(
        actual > initial,
        "retained segment did not increase real query usage"
    );
    rise_window(first.at, started, finish, sample, second.at, j1, j2)
}

fn rise_window(
    first: u64,
    start: u64,
    retained: u64,
    sample: u64,
    second: u64,
    j1: u64,
    j2: u64,
) -> Result<bool> {
    ensure!(
        first <= start && start <= retained && first <= sample && sample <= second,
        "inconsistent protection and allocation observations"
    );
    Ok(first < start && retained < sample && sample < second && j2 > j1)
}

#[cfg(test)]
mod rise_tests {
    use super::*;
    #[test]
    fn second_selection_cannot_backdate_allocation_to_its_sample() {
        assert!(rise_window(1, 2, 3, 4, 5, 100, 101).unwrap());
        assert!(!rise_window(1, 2, 4, 4, 5, 100, 101).unwrap());
        assert!(!rise_window(1, 2, 5, 4, 6, 100, 101).unwrap());
        assert!(!rise_window(1, 2, 3, 4, 5, 100, 100).unwrap());
        assert!(rise_window(1, 0, 3, 4, 5, 100, 101).is_err());
        assert!(rise_window(1, 2, 3, 6, 5, 100, 101).is_err());
    }
}
