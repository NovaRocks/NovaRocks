// SPDX-License-Identifier: Apache-2.0
//! Rebuild the Worker decision from positive live bytes and eligible
//! original attempts. Submission and the accepted first cause are distinct.
use super::*;

pub(super) fn declaration() -> ScenarioDeclaration {
    ScenarioDeclaration::member(file!())
}

pub(super) fn id(query: &Value) -> Result<(i64, i64)> {
    Ok((
        query[0].as_i64().context("missing query namespace")?,
        query[1].as_i64().context("missing query sequence")?,
    ))
}

/// The first Root batch of each statement. Exchange cuts these inputs at
/// 2 MiB, so every wide row arrives alone.
const FIRST_ROOT_BYTES: [u64; 3] = [2 * MIB, MIB, MIB];

pub(super) fn initial(h: &History, action: &Value) -> Result<()> {
    let initial = action["initial"]
        .as_array()
        .context("missing pre-allocation original balances")?;
    let tokens = action["participants"]
        .as_array()
        .context("missing held participants")?;
    ensure!(
        initial.len() == h.clients.len() && tokens.len() == initial.len(),
        "wrong initial holders"
    );
    let mut previous = u64::MAX;
    for (index, row) in initial.iter().enumerate() {
        let held = h
            .events
            .iter()
            .find(|event| {
                event["token"] == tokens[index]
                    && event["process"] == action["process"]
                    && event["phase"] == "arrived"
            })
            .context("no original Root hold")?;
        ensure!(
            held["point"] == "AcceptedRoot(1)"
                && row["query"] == *h.id(index)
                && row["attempt"] == 1,
            "different original or split Root batch"
        );
        let bytes = num(row, "q")?
            .checked_sub(num(row, "f")?)
            .context("negative initial materialized use")?;
        // The query still owns every row that has not reached the Root.
        let rows = if index == 2 { 1 } else { ROWS as u64 };
        let minimum = rows * FIRST_ROOT_BYTES[index];
        ensure!(
            num(held, "backing_bytes")? == FIRST_ROOT_BYTES[index]
                && bytes >= minimum
                && bytes < previous,
            "missing independent materialized Root input"
        );
        previous = bytes;
    }
    Ok(())
}

pub(super) fn retained(h: &History, action: &Value, first: u64, second: u64) -> Result<()> {
    let phase = |name: &str| -> Result<u64> {
        let event = h
            .events
            .iter()
            .find(|event| {
                event["token"] == action["participants"][0]
                    && event["process"] == action["process"]
                    && event["phase"] == name
                    && event["backing"] == "input"
            })
            .with_context(|| format!("missing original Root {name}"))?;
        ensure!(
            num(event, "backing_bytes")? == FIRST_ROOT_BYTES[0],
            "wrong retained Root size"
        );
        num(event, "at_ns")
    };
    let held = phase("retained")?;
    let released = phase("relinquished")?;
    ensure!(
        held <= first && second <= released && released <= num(action, "backings_released_ns")?,
        "original Root did not span the first two submissions"
    );
    Ok(())
}

pub(super) struct Submission {
    pub index: usize,
    pub at: u64,
    pub cycle: usize,
}

impl Submission {
    pub(super) fn verify_failure(&self, h: &History) -> Result<()> {
        let cycle = &h.cycles[self.cycle];
        let report = &cycle["protection"];
        ensure!(
            report["submission"]["transferred"] == true
                && report["submission"]["discarded"] == false,
            "unaccepted process failure"
        );
        let p = num(cycle, "p")?;
        let j = num(&cycle["after"], "j")?;
        let message = format!(
            "Worker process reached its memory limit of {} (jemalloc resident after purge {})",
            size(p),
            size(j)
        );
        let cause = h.failure(
            self.index,
            131079,
            "EXCEEDED_LOCAL_MEMORY_LIMIT",
            &message,
            "process",
        )?;
        let failure = &cause["failure"];
        let resource = &h.clients[self.index]["terminal"]["failure_fact"]["resource"];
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
            ensure!(
                failure["task"][key] == report["selected"][key],
                "attempt changed"
            );
        }
        Ok(())
    }
}

fn fresh(cycle: &Value) -> Result<()> {
    let bounds = &cycle["sample_bounds_ns"];
    let mut previous = num(cycle, "at_ns")?;
    for i in 0..2 {
        for j in 0..2 {
            let at = bounds[i][j].as_u64().context("missing sample boundary")?;
            ensure!(at >= previous, "sample order changed");
            previous = at;
        }
    }
    ensure!(
        previous <= num(cycle, "end_ns")?
            && cycle["purge"] == "succeeded"
            && num(&cycle["after"], "epoch")? > num(&cycle["before"], "epoch")?
            && num(&cycle["after"], "j")? >= num(cycle, "p")?,
        "no fresh post-purge process pressure"
    );
    Ok(())
}

// The slice includes both submissions, never a later pair that happened
// to meet the requested conditions. Resident need not be monotonically rising.
pub(super) fn continuous(cycles: &[Value], first: &Value) -> Result<()> {
    ensure!(cycles.len() >= 2, "missing second submission");
    for cycle in cycles {
        fresh(cycle)?;
    }
    for pair in cycles.windows(2) {
        ensure!(
            pair[0]["process"] == pair[1]["process"]
                && num(&pair[0], "cycle")?.checked_add(1) == Some(num(&pair[1], "cycle")?)
                && num(&pair[0], "end_ns")? <= num(&pair[1], "at_ns")?,
            "missing or overlapping protection cycles"
        );
    }
    let previous = cycles[cycles.len() - 1]["protection"]["candidates"]
        .as_array()
        .context("missing second candidate list")?
        .iter()
        .find(|row| row["query"] == *first)
        .context("first target released before reselection")?;
    ensure!(
        num(previous, "q")? > num(previous, "f")?
            && previous["attempts"]
                .as_array()
                .is_some_and(|attempts| attempts.iter().all(|a| a["target"].is_null())),
        "first target was not an ineligible live holder"
    );
    Ok(())
}

fn winner<'a>(h: &History, cycle: &'a Value, initial: bool) -> Result<Option<&'a Value>> {
    let report = &cycle["protection"];
    ensure!(
        report["covered"] == true,
        "incomplete process candidate evidence"
    );
    let mut best = None;
    let mut estimates = vec![0; h.clients.len()];
    for row in report["candidates"]
        .as_array()
        .context("missing process candidates")?
    {
        let estimate = num(row, "q")?
            .checked_sub(num(row, "f")?)
            .context("negative estimated use")?;
        ensure!(
            row["estimated"] == estimate && estimate > 0,
            "wrong materialized estimate"
        );
        let index = (0..h.clients.len())
            .find(|&i| h.id(i) == &row["query"])
            .context("unobserved candidate")?;
        let rank = (estimate, std::cmp::Reverse(id(&row["query"])?));
        for attempt in row["attempts"].as_array().context("missing attempts")? {
            let target = &attempt["target"];
            if target.is_null() {
                continue;
            }
            ensure!(
                target["query"] == row["query"]
                    && target["process"] == cycle["process"]
                    && target["attempt"] == attempt["attempt"],
                "target registration changed"
            );
            estimates[index] = estimate;
            if best.is_none_or(|(previous, _)| rank > previous) {
                best = Some((rank, target));
            }
        }
    }
    if initial {
        ensure!(
            estimates[0] >= 2 * ROWS as u64 * MIB
                && estimates[1] >= ROWS as u64 * MIB
                && estimates.iter().all(|&q| q > 0)
                && estimates.windows(2).all(|pair| pair[0] > pair[1]),
            "missing eligible materialized holders: {estimates:?}"
        );
    }
    Ok(best.map(|(_, target)| target))
}

pub(super) fn submissions(h: &History, competition: bool) -> Result<Vec<Submission>> {
    let mut issued: Vec<Submission> = vec![];
    for (i, cycle) in h.cycles.iter().enumerate() {
        let report = &cycle["protection"];
        let pressure = cycle["after"]["j"]
            .as_u64()
            .is_some_and(|j| Some(j) >= cycle["p"].as_u64());
        let due = issued.is_empty() || num(cycle, "spacing_ns")? >= MIN_SUBMISSION_NS;
        ensure!(
            report.is_object() == (pressure && due),
            "missing or premature Worker protection"
        );
        if report.is_null() {
            continue;
        }
        fresh(cycle)?;
        let submission = &report["submission"];
        let Some(selected) = winner(h, cycle, !competition && issued.is_empty())? else {
            ensure!(
                submission.is_null()
                    && report["selected"].is_null()
                    && report["outcome"] == "NoTarget",
                "submitted without a target"
            );
            continue;
        };
        ensure!(report["selected"] == *selected, "wrong ranked attempt");
        if submission.is_null() {
            ensure!(report["outcome"] == "Stale", "lost submission");
            continue;
        }
        let at = num(submission, "at_ns")?;
        ensure!(
            at >= cycle["sample_bounds_ns"][1][1]
                .as_u64()
                .context("missing sample end")?
                && at <= num(cycle, "end_ns")?
                && report["outcome"] == "Submitted"
                && submission["transferred"].is_boolean()
                && submission["discarded"].is_boolean()
                && submission["error"] == false,
            "invalid original submission"
        );
        if let Some(previous) = issued.last() {
            ensure!(
                at.checked_sub(previous.at)
                    .is_some_and(|elapsed| elapsed >= MIN_SUBMISSION_NS),
                "submission spacing violated"
            );
        }
        let index = (0..h.clients.len())
            .find(|&i| h.id(i) == &selected["query"])
            .context("unobserved target")?;
        issued.push(Submission {
            index,
            at,
            cycle: i,
        });
    }
    Ok(issued)
}
