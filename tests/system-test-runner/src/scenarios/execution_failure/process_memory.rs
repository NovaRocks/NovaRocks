// SPDX-License-Identifier: Apache-2.0
//! Reconstruct each local protection decision from original eligible
//! attempts. FE arbitration alone cannot witness post-purge resident bytes.
use super::{probe::*, *};

pub(super) fn declaration() -> ScenarioDeclaration {
    ScenarioDeclaration::member(file!())
}
pub(super) const LAYOUT: Layout = Layout(410, 24, 340);
pub(super) const SORT_ROWS: u64 = 3_145_728;
const NORMAL_WIDTH_KIB: u64 = 4096;
const NORMAL_PAYLOAD: i64 = ROWS * NORMAL_WIDTH_KIB as i64 * 1024;
// The sort holds 225 MiB when it enters Arrow and 249 MiB once Arrow has
// allocated its row indices. A balance between them proves that the original
// call is running, so a cancelled sort keeps its memory until that call ends.
const SORT_PAYLOAD: i64 = 240 * MIB as i64;

// The balance of the first query that must precede its competitor's launch.
// Below the process limit on its own, it leaves the crossing to that launch.
pub(super) fn first_payload(name: &str) -> i64 {
    if name == "normal" {
        NORMAL_PAYLOAD
    } else {
        SORT_PAYLOAD
    }
}

// Arrow performs the original lexical sort as a single batch operation.
// Order by several low-cardinality columns and a deterministic final key
// to keep the input and key columns referenced until the call returns.
fn sorting(tag: u64) -> Query {
    let keys = (4000000..=4000008)
        .map(|m| format!("CAST(k / {m} AS TINYINT)"))
        .collect::<Vec<_>>()
        .join(",");
    Query {
        sql: format!(
            "WITH SESSION novarocks_pipeline_dop = 1 SELECT k FROM memory_a.ns.sort_keys ORDER BY {keys}, k * {tag} % 1048573"
        ),
        expected: vec![],
        pause: false,
        offset_ms: 0,
    }
}
pub(super) fn loads() -> Vec<Load> {
    // Grow each payload in chunks once the sort is running. Appending one byte
    // at a time can outlast the interval between protection rounds.
    let fill = "x".repeat(64);
    vec![
        Load {
            name: "normal",
            queries: vec![
                Query::holder(NORMAL_WIDTH_KIB, 14, 0, "x"),
                Query::holder(3072, 4, 0, "x"),
            ],
        },
        Load {
            name: "slow",
            queries: vec![sorting(12289), Query::holder(1536, 14, 0, &fill)],
        },
        Load {
            name: "rising",
            queries: vec![
                sorting(12293),
                Query::holder(1536, 14, 0, &fill),
                Query::holder(640, 3, 0, &fill),
            ],
        },
    ]
}

const MIN_SUBMISSION_NS: u64 = 500_000_000;

// FE acts on the previous poll every second. Two 500 ms BE intervals
// plus sampling delays can exceed that second if FE sees growth right
// after the first submission. Use the second half of the first interval
// to allow for sampling delays and still grow before the second submission.
pub(super) fn growth_window(cycles: &[Value]) -> Result<Option<u64>> {
    let mut submissions = cycles
        .iter()
        .filter_map(|cycle| cycle["protection"]["submission"]["at_ns"].as_u64());
    let Some(first) = submissions.next() else {
        return Ok(None);
    };
    ensure!(
        submissions.next().is_none(),
        "second protection preceded the additional allocation"
    );
    let latest = cycles.last().context("missing Worker cycle")?;
    let elapsed = num(latest, "at_ns")?.saturating_sub(first);
    if elapsed < MIN_SUBMISSION_NS / 2 {
        return Ok(None);
    }
    ensure!(
        latest["purge"] == "succeeded" && num(&latest["after"], "j")? >= num(latest, "p")?,
        "pressure cleared before the additional allocation"
    );
    Ok(Some(elapsed))
}

fn size(bytes: u64) -> String {
    if bytes.is_multiple_of(MIB) {
        return format!("{}MB", bytes / MIB);
    }
    let n = (100 * bytes + MIB / 2) / MIB;
    format!("{}.{:02}MB", n / 100, n % 100)
}

pub(super) fn verify(h: &History, name: &str) -> Result<()> {
    let mut issued = Vec::new();
    ensure!(!h.decisions.is_empty(), "missing coordinator evidence");
    for cycle in &h.cycles {
        let report = &cycle["protection"];
        if report.is_null() {
            continue;
        }
        let p = num(cycle, "p")?;
        let j = num(&cycle["after"], "j")?;
        ensure!(
            cycle["purge"] == "succeeded" && j >= p && report["covered"] == true,
            "uncovered candidates or missing fresh purge"
        );
        let mut eligible = Vec::new();
        for row in report["candidates"]
            .as_array()
            .context("candidates missing")?
        {
            let estimate = num(row, "q")?
                .checked_sub(num(row, "f")?)
                .context("negative estimated use")?;
            ensure!(
                row["estimated"] == estimate && estimate > 0,
                "wrong materialized estimate"
            );
            for attempt in row["attempts"].as_array().context("attempts missing")? {
                let target = &attempt["target"];
                if !target.is_null() {
                    ensure!(
                        target["query"] == row["query"]
                            && target["process"] == cycle["process"]
                            && target["attempt"] == attempt["attempt"],
                        "target registration changed"
                    );
                    eligible.push((estimate, target));
                }
            }
        }
        if eligible.is_empty() {
            ensure!(
                report["submission"].is_null() && report["selected"].is_null(),
                "submitted without a target"
            );
            continue;
        }
        if issued.is_empty() {
            ensure!(
                eligible
                    .iter()
                    .map(|(_, target)| &target["query"])
                    .any(|id| id == h.id(1)),
                "no competing eligible holder"
            );
        }
        let best = eligible.iter().map(|v| v.0).max().unwrap();
        let selected = &report["selected"];
        ensure!(
            eligible
                .iter()
                .any(|&(estimate, target)| estimate == best && target == selected),
            "ineligible target or wrong ranking"
        );
        let submission = &report["submission"];
        if submission.is_null() {
            ensure!(report["outcome"] == "Stale", "lost submission");
            continue;
        }
        let at = num(submission, "at_ns")?;
        ensure!(
            at >= num(cycle, "at_ns")?
                && at <= num(cycle, "end_ns")?
                && submission["transferred"] == true
                && submission["discarded"] == false
                && submission["error"] == false,
            "original failure was not transferred"
        );
        if let Some(&(previous, _, _)) = issued.last() {
            ensure!(
                at >= previous + MIN_SUBMISSION_NS
                    && num(cycle, "spacing_ns")? >= MIN_SUBMISSION_NS,
                "submission spacing violated"
            );
        }
        let index = (0..h.clients.len())
            .find(|&i| h.id(i) == &selected["query"])
            .context("unobserved target")?;
        let message = format!(
            "Worker process reached its memory limit of {} (jemalloc resident after purge {})",
            size(p),
            size(j)
        );
        let cause = h.failure(
            index,
            131079,
            "EXCEEDED_LOCAL_MEMORY_LIMIT",
            &message,
            "process",
        )?;
        let failure = &cause["failure"];
        let resource = &h.clients[index]["terminal"]["failure_fact"]["resource"];
        ensure!(
            resource["constraint_scope"] == "Process"
                && resource["limit"] == p
                && resource["live"] == j
                && failure["scope"] == "Process"
                && failure["limit"] == p
                && failure["live"] == j,
            "physical and logical causes differ"
        );
        for key in ["stage", "task", "attempt", "process"] {
            ensure!(failure["task"][key] == selected[key], "attempt changed");
        }
        issued.push((at, index, j));
    }
    ensure!(
        issued.first().is_some_and(|v| v.1 == 0),
        "first protection did not target the largest holder"
    );
    for index in 0..h.clients.len() {
        if !issued.iter().any(|v| v.1 == index) {
            h.success(index)?;
        }
    }
    ensure!(
        h.decisions.iter().all(|row| row["requests"] == json!([])),
        "FE intervened"
    );
    let launch = h
        .timeline
        .iter()
        .find(|e| e["event"] == "submit" && e["client"] == 1)
        .context("missing second holder launch")?;
    let start = num(launch, "us")?;
    ensure!(
        h.samples
            .iter()
            .any(|s| num(s, "end_us").is_ok_and(|t| t <= start)
                && h.balance(s, 0, 0).is_ok_and(|q| q >= first_payload(name))),
        "missing original holder balance before competing launch"
    );
    if name == "normal" {
        ensure!(issued.len() == 1, "unexpected extra cancellation");
    } else {
        ensure!(
            issued.len() >= 2,
            "target released before next eligible round"
        );
        let second = h
            .cycles
            .iter()
            .find(|cycle| cycle["protection"]["submission"]["at_ns"] == issued[1].0)
            .unwrap();
        ensure!(
            second["protection"]["candidates"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["query"] == *h.id(0)
                    && item["attempts"]
                        .as_array()
                        .is_some_and(|attempts| attempts.iter().all(|a| a["target"].is_null()))),
            "no original ineligible holder"
        );
        ensure!(
            h.samples
                .last()
                .is_some_and(|s| h.balance(s, 0, 0).is_ok_and(|v| v == 0))
                && h.cycles
                    .iter()
                    .any(|c| c["at_ns"].as_u64().is_some_and(|t| t > issued[1].0)
                        && c["before"]["q"] == c["before"]["residual"]),
            "original balances did not drain"
        );
        if name == "rising" {
            ensure!(
                second["protection"]["candidates"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|item| item["query"] == *h.id(2)),
                "additional allocation not observed"
            );
            ensure!(issued[1].2 > issued[0].2, "resident did not rise");
        }
    }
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
