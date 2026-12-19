// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use serde::Serialize;

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
struct Sample {
    pid: u32,
    start: String,
    current: BTreeMap<String, u64>,
    total: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, Serialize, Default)]
pub struct DetachedWorkSnapshot {
    live: BTreeMap<String, Sample>,
    boundaries: Vec<(String, bool, Sample)>,
}

fn role(worker: Option<usize>) -> String {
    worker.map_or_else(|| "fe".into(), |i| format!("be-{i}"))
}

impl Sample {
    fn parse(pid: u32, start: String, worker: bool, body: &str) -> Result<Self> {
        let kinds: &[&str] = if worker {
            &["task", "node_execution", "root_producer"]
        } else {
            &[
                "statement",
                "publication",
                "artifact_cleanup",
                "success_residual",
                "logical_cleanup",
                "internal_compute",
                "blocking",
            ]
        };
        let reasons = ["deadline", "unproven_exit", "shutdown"];
        let mut current = BTreeMap::new();
        let mut total = BTreeMap::new();
        for line in body
            .lines()
            .filter(|s| s.starts_with("novarocks_detached_work_"))
        {
            let (metric, rest) = line
                .split_once('{')
                .context("missing detached work labels")?;
            let (labels, value) = rest
                .split_once('}')
                .context("missing detached work value")?;
            let value = value.trim().parse::<u64>()?;
            let label = |name: &str| {
                labels
                    .split(',')
                    .find_map(|kv| {
                        let (k, v) = kv.split_once('=')?;
                        (k == name).then_some(v.trim_matches('"'))
                    })
                    .with_context(|| format!("missing {name} label"))
            };
            let kind = label("kind")?;
            ensure!(kinds.contains(&kind), "foreign detached work kind {kind}");
            let old = match metric {
                "novarocks_detached_work_current" => current.insert(kind.to_owned(), value),
                "novarocks_detached_work_total" => {
                    let reason = label("reason")?;
                    ensure!(
                        reasons.contains(&reason),
                        "unknown detached work reason {reason}"
                    );
                    total.insert(format!("{kind}/{reason}"), value)
                }
                _ => bail!("unexpected detached work metric {metric}"),
            };
            ensure!(old.is_none(), "duplicate detached work sample {line}");
        }
        ensure!(
            current.len() == kinds.len() && total.len() == kinds.len() * reasons.len(),
            "incomplete detached work metrics: {current:?} {total:?}"
        );
        Ok(Self {
            pid,
            start,
            current,
            total,
        })
    }

    fn idle(&self) -> Result<()> {
        ensure!(
            self.current.values().all(|&n| n == 0),
            "unexpected detached work: {self:?}"
        );
        Ok(())
    }
    fn check(&self, after: &Self, kind: &str, current: u64, delta: u64) -> Result<()> {
        ensure!(
            (self.pid, &self.start) == (after.pid, &after.start),
            "detached work process changed without a launch boundary"
        );
        let selected = |key: &str| kind == "*" || key.split('/').next() == Some(kind);
        ensure!(
            kind == "*" || self.current.contains_key(kind),
            "unknown detached work kind {kind}"
        );
        let mut pending = 0;
        for (key, &n) in &after.current {
            ensure!(selected(key) || n == 0, "unexpected active {key}: {n}");
            pending += n;
        }
        let mut change = 0;
        for (key, &n) in &after.total {
            let before = self.total[key];
            ensure!(
                n >= before && (selected(key) || n == before),
                "unexpected counter change {key}: {before} -> {n}"
            );
            change += n - before;
        }
        ensure!(
            (pending, change) == (current, delta),
            "expected {kind} current={current} delta={delta}, observed current={pending} delta={change}"
        );
        Ok(())
    }
}

impl DetachedWorkSnapshot {
    pub fn assert_unchanged(&self, after: &Self) -> Result<()> {
        let mut live = self.live.clone();
        for sample in live.values() {
            sample.idle()?;
        }
        let history = after
            .boundaries
            .strip_prefix(self.boundaries.as_slice())
            .context("detached work launch history lost")?;
        for (key, starting, sample) in history {
            if *starting {
                sample.idle()?;
                ensure!(
                    live.insert(key.clone(), sample.clone()).is_none(),
                    "missing prior exit sample for {key}"
                );
            } else {
                live.remove(key)
                    .with_context(|| format!("missing baseline for {key}"))?
                    .check(sample, "*", 0, 0)
                    .with_context(|| format!("{key} before kill"))?;
            }
        }
        ensure!(
            live.keys().eq(after.live.keys()),
            "missing role samples after workload"
        );
        for (key, sample) in live {
            sample
                .check(&after.live[&key], "*", 0, 0)
                .with_context(|| format!("check {key}"))?;
        }
        Ok(())
    }

    pub fn assert_delta(
        &self,
        after: &Self,
        worker: Option<usize>,
        kind: &str,
        current: u64,
        total_delta: u64,
    ) -> Result<()> {
        let selected = role(worker);
        ensure!(
            self.live.contains_key(&selected)
                && self.live.keys().eq(after.live.keys())
                && self.boundaries == after.boundaries,
            "unexpected role replacement"
        );
        for (key, sample) in &self.live {
            let (k, c, d) = if key == &selected {
                (kind, current, total_delta)
            } else {
                ("*", 0, 0)
            };
            sample
                .check(&after.live[key], k, c, d)
                .with_context(|| format!("check {key}"))?;
        }
        Ok(())
    }
}

impl CrossProcessCluster {
    fn sample_work(&self, worker: Option<usize>) -> Result<Sample> {
        let (identity, port) = match worker {
            Some(i) => (&self.be_launch_identities[i], self.runtime.be[i].http),
            None => (&self.fe_launch_identity, self.runtime.fe_trino_port),
        };
        let timeout = self
            .scenario_deadline
            .map(|d| remaining_until(d, "sample detached work"))
            .transpose()?
            .unwrap_or(TOPOLOGY_IO_TIMEOUT_CAP)
            .min(TOPOLOGY_IO_TIMEOUT_CAP);
        let metrics = scrape_prometheus_metrics(&self.rpc_trust_fixture, port, timeout)
            .with_context(|| format!("sample detached work on {}", role(worker)))?;
        process_resources::recheck_process_launch_identity(identity)?;
        Sample::parse(
            identity.pid,
            identity.process_start_token.clone(),
            worker.is_some(),
            &metrics,
        )
    }

    pub(super) fn work_boundary(&mut self, worker: Option<usize>, starting: bool) -> Result<()> {
        if self.work_history.is_none() {
            return Ok(());
        }
        let key = role(worker);
        let history = self.work_history.as_ref().unwrap();
        if !starting
            && history
                .boundaries
                .iter()
                .rev()
                .find(|(k, _, _)| *k == key)
                .is_some_and(|(_, started, _)| !*started)
        {
            return Ok(());
        }
        let sample = self.sample_work(worker)?;
        self.work_history
            .as_mut()
            .unwrap()
            .boundaries
            .push((key, starting, sample));
        Ok(())
    }

    pub fn detached_work(&self) -> Result<DetachedWorkSnapshot> {
        let mut snapshot = self.work_history.clone().unwrap_or_default();
        for worker in std::iter::once(None).chain((0..self.be_processes.len()).map(Some)) {
            let key = role(worker);
            if snapshot
                .boundaries
                .iter()
                .rev()
                .find(|(k, _, _)| *k == key)
                .is_some_and(|(_, started, _)| !*started)
            {
                continue;
            }
            snapshot.live.insert(key, self.sample_work(worker)?);
        }
        Ok(snapshot)
    }
}

#[cfg(test)]
mod tests {
    // Exercise the private parser and comparisons with deterministic process epochs.
    use super::*;

    #[test]
    fn scrape_checks_all_reasons_and_detects_a_retired_item() {
        let mut text = String::new();
        for kind in ["task", "node_execution", "root_producer"] {
            text.push_str(&format!(
                "novarocks_detached_work_current{{kind=\"{kind}\"}} 0\n"
            ));
            for reason in ["deadline", "shutdown", "unproven_exit"] {
                text.push_str(&format!(
                    "novarocks_detached_work_total{{reason=\"{reason}\",kind=\"{kind}\"}} 0\n"
                ));
            }
        }
        let parse = |s: &str| Sample::parse(1, "start".into(), true, s);
        let before = parse(&text).unwrap();
        assert!(parse(&text.lines().skip(1).collect::<Vec<_>>().join("\n")).is_err());
        let after = parse(&text.replacen("task\"} 0", "task\"} 1", 2)).unwrap();
        before.check(&after, "task", 1, 1).unwrap();
        let mut retired = after;
        retired.current.insert("task".into(), 0);
        assert!(before.check(&retired, "*", 0, 0).is_err());
        before.check(&retired, "task", 0, 1).unwrap();
    }

    #[test]
    fn replacement_cannot_hide_a_previous_process_increment() {
        let sample = Sample {
            pid: 1,
            start: "a".into(),
            current: BTreeMap::from([("statement".into(), 0)]),
            total: BTreeMap::from([("statement/deadline".into(), 0)]),
        };
        let mut replacement = sample.clone();
        replacement.start = "b".into();
        let initial = DetachedWorkSnapshot {
            live: BTreeMap::from([("fe".into(), sample.clone())]),
            boundaries: vec![],
        };
        let mut final_sample = DetachedWorkSnapshot {
            live: BTreeMap::from([("fe".into(), replacement.clone())]),
            boundaries: vec![],
        };
        assert!(initial.assert_unchanged(&final_sample).is_err());
        final_sample.boundaries.push(("fe".into(), false, sample));
        final_sample
            .boundaries
            .push(("fe".into(), true, replacement));
        initial.assert_unchanged(&final_sample).unwrap();
        *final_sample.boundaries[0]
            .2
            .total
            .values_mut()
            .next()
            .unwrap() = 1;
        assert!(initial.assert_unchanged(&final_sample).is_err());
    }
}
