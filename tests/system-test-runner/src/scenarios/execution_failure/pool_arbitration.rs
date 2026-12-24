// SPDX-License-Identifier: Apache-2.0
//! Two original aggregations must wait together. Unlike the wide-string
//! ranking case, only actual positive, outstanding growth can witness this.

use super::{probe::*, *};

pub(super) fn declaration() -> ScenarioDeclaration {
    ScenarioDeclaration::member(file!())
}
// With both local gathers, one pending resize brings the builds to
// 45-46 MB and two bring them to 53 MB. Place the pool between those
// readings so the leader can keep growing while the second catches up.
// The 126 MiB process bound puts the observed 120-131 MB resident
// plateau above the purge trigger and below local protection.
pub(super) const LAYOUT: Layout = Layout(140, 78, 48);
pub(super) const HOLD: &str =
    novarocks_dev_controls::QueryLifecycleFaultKind::SplitConsumptionHold.as_str();

pub(super) fn loads() -> Vec<Load> {
    vec![Load {
        name: "arbitration",
        // With both gathers on A, the first build can exhaust 196,608
        // rows before its competitor parks. Give both builds more batches
        // below the next directory resize at 229,376 groups. The observed
        // blocked reservations still decide the victim.
        queries: vec![Query::groups(225_280, 1, 0), Query::groups(221_184, 1, 8)],
    }]
}

pub(super) fn verify(h: &History, check: &Check) -> Result<()> {
    let windows = [h.windows(0)?, h.windows(1)?];
    ensure!(
        windows[0].iter().any(
            |&(a, b, _)| windows[1].iter().any(|&(c, d, _)| a.max(c) < b.min(d)
                && h.cycles.iter().any(|cycle| {
                    cycle["purge"] == "succeeded"
                        && cycle["after"]["j"].as_u64() < cycle["p"].as_u64()
                        && cycle["after"]["q"].as_u64() >= cycle["capacity"].as_u64()
                        && cycle["at_ns"].as_u64().is_some_and(|v| v > a.max(c))
                        && cycle["end_ns"].as_u64().is_some_and(|v| v < b.min(d))
                }))
        ),
        "no overlapping growth with full pool after reclamation"
    );
    ensure!(
        h.cycles.iter().all(|c| c["protection"].is_null()),
        "Worker intervened"
    );
    let requests = h
        .decisions
        .iter()
        .flat_map(|round| {
            round["requests"]
                .as_array()
                .into_iter()
                .flatten()
                .map(move |r| (round, r))
        })
        .collect::<Vec<_>>();
    let [(round, request)] = requests.as_slice() else {
        anyhow::bail!("expected one FE pressure decision")
    };
    ensure!(
        round["decision"] == "pressure"
            && round["previous"].is_null()
            && round["published"] == true
            && round["policy"] == "TotalReservationOnBlockedNodes"
            && round["version"].is_u64()
            && request["reason"] == "pressure"
            && request["stage"] == "pressure"
            && request["result"] == "requested",
        "missing successful submission"
    );
    let nodes = round["nodes"].as_array().context("missing node view")?;
    ensure!(nodes.len() == BACKENDS, "incomplete Worker set");
    let mut totals = [0u128; 2];
    let mut blocked = [0u128; 2];
    let mut trigger = [false; 2];
    for (i, process) in check.workers.iter().enumerate() {
        let node = nodes
            .iter()
            .find(|n| n["process"] == process.to_string())
            .context("missing Worker")?;
        ensure!(
            !node["membership"].is_null() && node["state"].is_string(),
            "missing registration"
        );
        ensure!(
            node["usable"] == true || i != 0,
            "missing original Worker A report"
        );
        if node["usable"] != true {
            continue;
        }
        ensure!(
            node["last_success_us"].is_u64()
                && node["error"].is_null()
                && node["residual"].is_i64()
                && node["completed"] == node["fresh"],
            "missing usable report"
        );
        let capacity = num(node, "capacity")?;
        let full = i128::from(node["accounted"].as_i64().context("signed report")?)
            >= i128::from(capacity);
        ensure!(
            capacity <= check.pools[i] && (i != 0 || full),
            "invalid capacity or A not full"
        );
        for item in node["balances"]
            .as_array()
            .context("missing candidate balances")?
        {
            let id = json!([item[0], item[1]]);
            if let Some(index) = (0..2).find(|&i| h.id(i) == &id) {
                let value = item[2].as_i64().context("missing balance")?.max(0) as u128;
                ensure!(
                    value < u128::from(check.node_limits[i]),
                    "node limit reached"
                );
                totals[index] += value;
                if full {
                    blocked[index] += value;
                    trigger[index] |= node["fresh"] == true && value > 0;
                }
            }
        }
    }
    ensure!(
        trigger.contains(&true) && blocked[0] != blocked[1] && blocked.iter().all(|&q| q > 0),
        "no strict ranking"
    );
    let winner = usize::from(blocked[0] < blocked[1]);
    for stage in ["limit", "pressure"] {
        let traversal = &round[stage];
        ensure!(traversal["coverage"] == "complete", "incomplete traversal");
        let candidates = traversal["candidates"]
            .as_array()
            .context("missing traversal")?;
        ensure!(candidates.len() == 2, "unexpected candidates");
        for i in 0..2 {
            let entry = candidates
                .iter()
                .find(|c| c["id"] == *h.id(i))
                .context("query did not participate")?;
            ensure!(
                entry["total"] == totals[i].to_string()
                    && entry["blocked"] == blocked[i].to_string()
                    && entry["trigger"] == trigger[i]
                    && entry["user_limit"] == DEFAULT_USER
                    && entry["total_limit"] == DEFAULT_TOTAL
                    && totals[i] < u128::from(DEFAULT_USER),
                "wrong stage scores"
            );
            if i == winner {
                ensure!(
                    entry["generation"] == request["generation"],
                    "wrong generation"
                );
            }
        }
    }
    ensure!(
        request["id"] == *h.id(winner),
        "FE chose a different target"
    );
    let cause = h.failure(
        winner,
        131076,
        "CLUSTER_OUT_OF_MEMORY",
        "Query killed because the cluster is out of memory. Please try again in a few minutes.",
        "pressure",
    )?;
    ensure!(
        cause["generation"] == request["generation"],
        "failure generation changed"
    );
    h.success(1 - winner)?;
    ensure!(
        windows[1 - winner].iter().any(|w| w.2),
        "survivor did not resume"
    );
    Ok(())
}
