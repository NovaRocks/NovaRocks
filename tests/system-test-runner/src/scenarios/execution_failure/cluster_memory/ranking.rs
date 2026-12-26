// SPDX-License-Identifier: Apache-2.0

//! The independent reader witnesses the workload. Only an original FE
//! traversal can supply the input version and the accepted generation.

use super::*;
use probe::num;

mod batch;
#[cfg(test)]
mod tests;

const LIMIT: u64 = limits::LIMIT_MB * MIB;

#[derive(Clone, Copy)]
enum Load {
    Pair { reverse: bool },
    Cross,
    Distributed(Case),
}

impl Load {
    fn limits(self) -> (u64, u64) {
        match self {
            Self::Distributed(Case::User) => (LIMIT, DEFAULT_TOTAL),
            Self::Distributed(Case::Total) => (DEFAULT_USER, LIMIT),
            _ => (DEFAULT_USER, DEFAULT_TOTAL),
        }
    }
}

struct Trial<'a> {
    check: &'a Check,
    load: Load,
    ids: &'a [QueryId],
    generations: Vec<Option<u64>>,
}

#[derive(Default)]
struct Score {
    bytes: [u64; BACKENDS],
    total: u128,
    blocked: u128,
    trigger: bool,
}

struct View {
    scores: Vec<Score>,
    full: [bool; BACKENDS],
}

impl View {
    fn read(check: &Check, ids: &[QueryId], sample: &Value) -> Result<Self> {
        let nodes = sample["nodes"]
            .as_array()
            .context("missing memory reports")?;
        ensure!(nodes.len() == BACKENDS, "incomplete membership");
        let mut scores: Vec<_> = ids.iter().map(|_| Score::default()).collect();
        let mut full = [false; BACKENDS];
        for (index, process) in check.workers.iter().enumerate() {
            let node = nodes
                .iter()
                .find(|n| n["process"] == process.to_string())
                .context("original Worker missing")?;
            // The FE retains the last success for diagnostics after a failure.
            // Its bytes no longer contribute to either ranking.
            if node["usable"] != true {
                ensure!(node["fresh"] == false, "missing usable independent report");
                continue;
            }
            ensure!(
                node["error"].is_null() && node["residual"].is_i64(),
                "invalid memory report"
            );
            if sample.get("policy").is_some() {
                ensure!(
                    node["state"].is_string()
                        && node["membership"].is_array()
                        && node["fresh"] == node["completed"]
                        && num(node, "last_success_us")? <= num(sample, "now_us")?,
                    "unattributed FE report for {process}"
                );
            }
            full[index] = report_full(node, check.pools[index])?;
            let balances = node["balances"].as_array().context("missing balances")?;
            for (id, score) in ids.iter().zip(&mut scores) {
                let Some(item) = balances
                    .iter()
                    .find(|b| b[0] == id.high() && b[1] == id.low())
                else {
                    continue;
                };
                let amount = item[2].as_i64().context("missing signed balance")?.max(0) as u64;
                ensure!(
                    amount < check.node_limits[index],
                    "node limit reached on {process}"
                );
                score.bytes[index] = amount;
                score.total += u128::from(amount);
                if full[index] {
                    score.blocked += u128::from(amount);
                    score.trigger |= node["fresh"] == true && amount > 0;
                }
            }
        }
        Ok(Self { scores, full })
    }

    // Check the load construction separately from the policy's comparison.
    fn witness(&self, load: Load, preparing: bool) -> Result<()> {
        let near = |amount: u64, units: u64| amount.abs_diff(units * UNIT_BYTES) <= UNIT_BYTES;
        let a = self.scores[0].bytes;
        ensure!(
            self.scores
                .iter()
                .all(|s| s.total < u128::from(DEFAULT_USER)),
            "default limit reached"
        );
        match load {
            Load::Distributed(_) => {
                ensure!(
                    self.full == [false; BACKENDS] && a.into_iter().all(|v| near(v, 6)),
                    "expected three non-full distributed balances: {a:?}"
                );
                ensure!(
                    self.scores[0].total > u128::from(LIMIT)
                        && a.iter()
                            .all(|&v| self.scores[0].total - u128::from(v) <= u128::from(LIMIT)),
                    "limit crossing did not require all Workers"
                );
            }
            Load::Pair { reverse } => {
                let b = self.scores[1].bytes;
                let (high, low) = if reverse { (b, a) } else { (a, b) };
                ensure!(
                    self.full == [true, false, false]
                        && near(high[0], 8)
                        && near(low[0], 5)
                        && high[1..].iter().chain(&low[1..]).all(|&v| v <= UNIT_BYTES),
                    "missing distinct local reservations: {a:?} {b:?}"
                );
            }
            Load::Cross => {
                let b = self.scores[1].bytes;
                ensure!(
                    self.full == [!preparing, false, false]
                        && near(a[0], if preparing { 0 } else { 8 })
                        && a[1..] == [0, 0]
                        && near(b[0], if preparing { 0 } else { 5 })
                        && near(b[1], 6)
                        && near(b[2], 6),
                    "invalid cross ranking input: {a:?} {b:?}"
                );
                ensure!(
                    preparing
                        || (self.scores[0].blocked > self.scores[1].blocked
                            && self.scores[0].total < self.scores[1].total),
                    "blocked and global rankings do not disagree"
                );
            }
        }
        Ok(())
    }

    fn expected(&self, ids: &[QueryId], limits: (u64, u64)) -> Option<(usize, &'static str)> {
        for (i, score) in self.scores.iter().enumerate() {
            if score.total > u128::from(limits.0) {
                return Some((i, "user"));
            }
            if score.total > u128::from(limits.1) {
                return Some((i, "total"));
            }
        }
        if !self.scores.iter().any(|s| s.trigger) {
            return None;
        }
        let chosen =
            (0..ids.len()).min_by_key(|&i| (std::cmp::Reverse(self.scores[i].blocked), ids[i]))?;
        Some((chosen, "pressure"))
    }
}

impl<'a> Trial<'a> {
    fn new(check: &'a Check, load: Load, ids: &'a [QueryId]) -> Result<Self> {
        match load {
            Load::Distributed(_) => ensure!(ids.len() == 1, "expected one distributed statement"),
            _ => ensure!(
                ids.len() == 2 && ids[0] != ids[1],
                "expected distinct originals"
            ),
        }
        if !matches!(load, Load::Pair { .. }) {
            ensure!(
                check.pools == [12 * UNIT_BYTES; BACKENDS]
                    && check.node_limits == [10 * UNIT_BYTES; BACKENDS],
                "incorrect distributed memory layout"
            );
        }
        Ok(Self {
            check,
            load,
            ids,
            generations: vec![None; ids.len()],
        })
    }

    fn independent(&self, samples: &[Value], phase: &str) -> Result<()> {
        let sample = samples
            .iter()
            .find(|sample| sample["phase"] == phase && sample["clients_in_flight"] == true)
            .with_context(|| format!("missing {phase} reading while originals active"))?;
        View::read(self.check, self.ids, sample)?.witness(self.load, phase == "prepare")
    }

    fn traversal(&mut self, stage: &Value, view: &View) -> Result<()> {
        ensure!(stage["coverage"] == "complete", "incomplete traversal");
        let candidates = stage["candidates"]
            .as_array()
            .context("missing traversal")?;
        ensure!(
            candidates.len() == self.ids.len(),
            "incomplete candidate set"
        );
        let (user, total) = self.load.limits();
        for (i, id) in self.ids.iter().enumerate() {
            let c = candidates
                .iter()
                .find(|c| c["id"] == query_key(*id))
                .context("missing original")?;
            let score = &view.scores[i];
            let generation = num(c, "generation")?;
            ensure!(
                *self.generations[i].get_or_insert(generation) == generation
                    && c["user_limit"] == user
                    && c["total_limit"] == total
                    && c["total"] == score.total.to_string()
                    && c["blocked"] == score.blocked.to_string()
                    && c["trigger"] == score.trigger,
                "candidate does not match original generation, limits or scores: {c}"
            );
        }
        Ok(())
    }

    // Stop at the first version that requires action, even if later reports
    // would supply a better witness for an earlier decision.
    fn decision(&mut self, round: &Value, view: &View) -> Result<Option<(usize, u64)>> {
        ensure!(
            round["policy"] == "TotalReservationOnBlockedNodes" && round["previous"].is_null(),
            "unexpected policy or pending pressure target"
        );
        self.traversal(&round["limit"], view)?;
        let expected = view.expected(self.ids, self.load.limits());
        if matches!(expected, Some((_, "user" | "total"))) {
            ensure!(
                round["pressure"]["coverage"] == "skipped"
                    && round["pressure"]["skip_reason"] == "limit_requested",
                "pressure ran after limit"
            );
        } else {
            self.traversal(&round["pressure"], view)?;
        }
        let requests = round["requests"]
            .as_array()
            .context("missing submission record")?;
        let Some((index, reason)) = expected else {
            ensure!(
                requests.is_empty() && round["decision"] == "no_trigger",
                "premature FE decision"
            );
            return Ok(None);
        };
        let [request] = requests.as_slice() else {
            anyhow::bail!("expected one submission on this version")
        };
        let stage = if reason == "pressure" {
            "pressure"
        } else {
            "limit"
        };
        let generation = self.generations[index].context("missing candidate generation")?;
        ensure!(
            round["published"] == true
                && round["decision"] == stage
                && request["stage"] == stage
                && request["id"] == query_key(self.ids[index])
                && request["generation"] == generation
                && request["reason"] == reason
                && request["result"] == "requested"
                && num(request, "returned_us")? >= num(round, "now_us")?,
            "wrong or unsuccessful memory request: {request}"
        );
        view.witness(self.load, false)?;
        Ok(Some((index, generation)))
    }
}

impl Check {
    pub(super) fn prepared(
        &self,
        ids: &[QueryId],
        samples: &[Value],
        rounds: &[Value],
    ) -> Result<()> {
        let mut trial = Trial::new(self, Load::Cross, ids)?;
        trial.independent(samples, "prepare")?;
        trial.run(rounds, true)?;
        Ok(())
    }

    pub(super) fn verify(
        &self,
        case: Case,
        ids: &[QueryId],
        samples: &[Value],
        rounds: &[Value],
    ) -> Result<Option<usize>> {
        let load = if case == Case::Pressure {
            Load::Cross
        } else {
            Load::Distributed(case)
        };
        let mut trial = Trial::new(self, load, ids)?;
        if case == Case::Pressure {
            trial.independent(samples, "prepare")?;
        }
        trial.independent(samples, "trigger")?;
        Ok(trial.run(rounds, false)?.map(|(index, _)| index))
    }
}

pub(super) fn pair(
    check: &Check,
    ids: &[QueryId],
    samples: &[Value],
    rounds: &[Value],
    reverse: bool,
) -> Result<(usize, u64)> {
    let mut trial = Trial::new(check, Load::Pair { reverse }, ids)?;
    ensure!(
        samples.iter().any(|s| View::read(check, ids, s)
            .and_then(|v| v.witness(trial.load, false))
            .is_ok()),
        "both original reservations were never observed together"
    );
    trial
        .run(rounds, false)?
        .context("missing dual-wait arbitration")
}

pub(super) fn declaration() -> ScenarioDeclaration {
    let mut declaration = ScenarioDeclaration::container(file!());
    declaration
        .owned_inputs
        .extend(batch::declaration().owned_inputs);
    declaration
}

// The physical measurement leaves sampling entirely natural. Only the actual
// request version can establish the selection, even if other versions match.
pub(super) fn natural_pair(
    check: &Check,
    ids: &[QueryId],
    rounds: &[Value],
    reverse: bool,
) -> Result<(usize, u64)> {
    let mut trial = Trial::new(check, Load::Pair { reverse }, ids)?;
    let mut decision = None;
    for round in rounds {
        let requests = round["requests"]
            .as_array()
            .context("missing FE submissions")?;
        if requests.is_empty() {
            continue;
        }
        ensure!(decision.is_none(), "multiple natural requests");
        let view = View::read(check, ids, round)?;
        decision = trial.decision(round, &view)?;
    }
    decision.context("missing natural pressure request")
}

// An accepted Root request may still lose to cancellation or another error.
// Check the logical writer's original choice separately from the client page.
pub(super) fn conclusions(ids: &[QueryId], rounds: &[Value], conclusions: &[Value]) -> Result<()> {
    for &id in ids {
        let key = query_key(id);
        let mut rows = conclusions.iter().filter(|c| c["id"] == key);
        let row = rows
            .next()
            .with_context(|| format!("missing original conclusion for {id}"))?;
        ensure!(
            rows.next().is_none(),
            "multiple original conclusions for {id}"
        );
        let mut candidates = rounds
            .iter()
            .filter_map(|r| r["limit"]["candidates"].as_array())
            .flatten();
        let original = candidates
            .find(|c| c["id"] == key)
            .context("original not observed in FE traversal")?;
        let generation = num(original, "generation")?;
        ensure!(
            row["generation"] == generation,
            "original generation changed for {id}"
        );
        let mut requests = rounds
            .iter()
            .filter_map(|r| r["requests"].as_array())
            .flatten()
            .filter(|r| r["id"] == key);
        if let Some(request) = requests.next() {
            ensure!(
                requests.next().is_none()
                    && request["result"] == "requested"
                    && request["generation"] == generation
                    && row["conclusion"] == "Failed"
                    && row["failure"]["reason"] == request["reason"],
                "request lost to another cause: {row}"
            );
        } else {
            ensure!(
                row["conclusion"] == "Succeeded" && row["failure"].is_null(),
                "unselected statement did not succeed: {row}"
            );
        }
    }
    Ok(())
}
