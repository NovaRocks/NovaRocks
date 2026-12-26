// SPDX-License-Identifier: Apache-2.0

//! Follow each permit through the original Manager rounds, including those
//! where only a subset of the requested reports have been published.

use super::*;

pub(super) fn declaration() -> ScenarioDeclaration {
    ScenarioDeclaration::container(file!())
}

fn drained(probe: &Value) -> Result<()> {
    ensure!(
        probe["pending"] == 0
            && probe["calls"] == 0
            && probe["queued"] == 0
            && probe["dirty"] == false,
        "probe batch did not settle: {probe}"
    );
    Ok(())
}

fn node<'a>(round: &'a Value, process: &str) -> Result<&'a Value> {
    round["nodes"]
        .as_array()
        .and_then(|nodes| nodes.iter().find(|n| n["process"] == process))
        .with_context(|| format!("missing original Worker {process}"))
}

fn balance(report: &Value, id: QueryId) -> Option<&Value> {
    report["balances"]
        .as_array()?
        .iter()
        .find(|v| v[0] == id.high() && v[1] == id.low())
}

struct Batch {
    phase: &'static str,
    issued: Option<u64>,
    received: [bool; BACKENDS],
}

impl Batch {
    fn new(phase: &'static str) -> Self {
        Self {
            phase,
            issued: None,
            received: [false; BACKENDS],
        }
    }

    fn advance(
        &mut self,
        trial: &Trial<'_>,
        prev: &Value,
        round: &Value,
        decided: bool,
    ) -> Result<()> {
        let probe = &round["probe"];
        let now = num(round, "now_us")?;
        let dispatched = probe["dispatched"]
            .as_array()
            .context("missing dispatch evidence")?;
        let reads = probe["reads"].as_array().context("missing read evidence")?;
        let issue = probe["permit"] == self.phase;
        if issue {
            ensure!(
                self.issued.replace(now).is_none() && dispatched.len() == BACKENDS,
                "missing or repeated probe batch"
            );
        } else {
            ensure!(
                probe["permit"].is_null() && dispatched.is_empty(),
                "unpermitted batch"
            );
        }
        let published = !reads.is_empty();
        ensure!(
            probe["phase"]
                == if self.issued.is_some() {
                    self.phase
                } else {
                    "paused"
                }
                && num(round, "round")? == num(prev, "round")? + 1
                && now >= num(prev, "now_us")?
                && num(probe, "at_us")? >= now
                && round["published"] == published
                && num(round, "version")? == num(prev, "version")? + u64::from(published),
            "missing or inconsistent publication in round {}",
            round["round"]
        );
        let mut matched = 0;
        for (i, worker) in trial.check.workers.iter().enumerate() {
            let process = worker.to_string();
            let old = node(prev, &process)?;
            let current = node(round, &process)?;
            ensure!(
                (!issue || dispatched.iter().any(|p| *p == process))
                    && current["state"].is_string()
                    && current["membership"].is_array()
                    && current["membership"] == old["membership"],
                "changed membership for {worker}"
            );
            if let Some(read) = reads.iter().find(|r| r["process"] == process) {
                matched += 1;
                let start = num(read, "started_us")?;
                let end = num(current, "last_success_us")?;
                ensure!(
                    !issue
                        && !self.received[i]
                        && read["invalidated"] == false
                        && read["membership"] == current["membership"]
                        && self.issued.is_some_and(|t| t <= start)
                        && start <= end
                        && end <= now
                        && current["completed"] == true
                        && current["fresh"] == true
                        && current["usable"] == true
                        && current["error"].is_null(),
                    "failed, stale or repeated response from {worker}"
                );
                self.received[i] = true;
            } else {
                // An old report can contribute, but may not change between
                // publications. Balances are redacted once the original exits.
                ensure!(
                    current["completed"] == false
                        && current["fresh"] == false
                        && [
                            "usable",
                            "last_success_us",
                            "error",
                            "capacity",
                            "accounted",
                            "residual"
                        ]
                        .iter()
                        .all(|&key| current[key] == old[key])
                        && (decided
                            || trial
                                .ids
                                .iter()
                                .all(|&id| balance(current, id) == balance(old, id))),
                    "unpublished change to {worker} report"
                );
            }
        }
        ensure!(matched == reads.len(), "unexpected probe result");
        Ok(())
    }
}

impl Trial<'_> {
    pub(super) fn run(
        &mut self,
        rounds: &[Value],
        prepare_only: bool,
    ) -> Result<Option<(usize, u64)>> {
        // A reverse run may have its own launch. Bind to the actual permit
        // carrying these originals, never a repetition number or load name.
        let first = if matches!(self.load, Load::Cross) {
            "prepare"
        } else {
            "trigger"
        };
        let mut permits = rounds.iter().filter(|r| {
            r["probe"]["permit"] == first
                && r["limit"]["candidates"]
                    .as_array()
                    .is_some_and(|candidates| {
                        self.ids
                            .iter()
                            .all(|&id| candidates.iter().any(|c| c["id"] == query_key(id)))
                    })
        });
        let permit = permits
            .next()
            .context("missing permit for original statements")?;
        ensure!(
            permits.next().is_none(),
            "duplicate permit for original statements"
        );
        let window = num(&permit["probe"], "window")?;
        let mut rounds = rounds.iter().filter(|r| r["probe"]["window"] == window);
        let drain = rounds
            .find(|r| r["probe"]["ack"] == "drain")
            .context("missing drain acknowledgement")?;
        drained(&drain["probe"])?;
        ensure!(
            drain["probe"]["unresolved"] == false,
            "unresolved request at drain"
        );
        for process in &self.check.workers {
            let old = node(drain, &process.to_string())?;
            ensure!(
                self.ids
                    .iter()
                    .all(|&id| balance(old, id).is_none_or(|v| v[2] == 0)),
                "original query already had a balance before admission"
            );
        }
        let mut previous = drain;
        let mut batch = Batch::new(first);
        let mut requested = None;
        for round in rounds {
            let probe = &round["probe"];
            batch.advance(self, previous, round, requested.is_some())?;
            previous = round;
            let requests = round["requests"]
                .as_array()
                .context("missing FE submissions")?;
            if batch.issued.is_none() || requested.is_some() {
                ensure!(requests.is_empty(), "request outside the decision window");
            } else {
                let view = View::read(self.check, self.ids, round)?;
                requested = self
                    .decision(round, &view)
                    .with_context(|| format!("invalid decision on version {}", round["version"]))?;
                if batch.phase == "prepare" {
                    ensure!(requested.is_none(), "pressure before A was released");
                }
            }
            if probe["ack"].is_null() {
                continue;
            }
            ensure!(
                probe["ack"] == batch.phase && batch.received == [true; BACKENDS],
                "batch acknowledged without all original results"
            );
            drained(probe)?;
            if batch.phase == "prepare" {
                View::read(self.check, self.ids, round)?.witness(self.load, true)?;
                if prepare_only {
                    return Ok(None);
                }
                batch = Batch::new("trigger");
            } else {
                if matches!(self.load, Load::Distributed(Case::Success)) {
                    ensure!(requested.is_none(), "request in success control");
                    View::read(self.check, self.ids, round)?.witness(self.load, false)?;
                } else {
                    ensure!(
                        requested.is_some(),
                        "missing decision by end of trigger batch"
                    );
                }
                return Ok(requested);
            }
        }
        anyhow::bail!("incomplete {} batch for window {window}", batch.phase)
    }
}
