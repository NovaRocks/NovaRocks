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

//! An exclusive test session can withhold new reads. The Manager still owns
//! every timer, completion, publication, policy traversal and RPC slot.
use super::{
    Arbitration, BTreeMap, BTreeSet, Clock, Instant, MemoryReader, RoundObserver, Sampler,
    WorkerProcessId, watch,
};
use novarocks_dev_controls::memory::{ProbeControl, ProbeStep};
use serde_json::{Value, json};
use std::sync::{Arc, OnceLock};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) enum Phase {
    #[default]
    Natural,
    Paused,
    Pending(ProbeStep),
}

fn name(step: ProbeStep) -> &'static str {
    match step {
        ProbeStep::Drain => "drain",
        ProbeStep::Prepare => "prepare",
        ProbeStep::Trigger => "trigger",
        ProbeStep::Resume => "resume",
    }
}

impl Phase {
    fn label(self) -> &'static str {
        match self {
            Self::Natural => "natural",
            Self::Paused => "paused",
            Self::Pending(step) => name(step),
        }
    }

    pub(super) fn dispatch(self, permit: Option<ProbeStep>) -> bool {
        self == Self::Natural
            || matches!(
                permit,
                Some(ProbeStep::Prepare | ProbeStep::Trigger | ProbeStep::Resume)
            )
    }

    pub(super) fn ready(self, sampler: &Sampler, unresolved: bool) -> Option<ProbeStep> {
        match self {
            Self::Pending(ProbeStep::Resume) => Some(ProbeStep::Resume),
            Self::Pending(ProbeStep::Drain) if unresolved => None,
            Self::Pending(step) if sampler.drained() => Some(step),
            _ => None,
        }
    }
}

type Members = BTreeMap<WorkerProcessId, (u64, u64)>;

struct Read {
    membership: (u64, u64),
    started: Arc<OnceLock<Instant>>,
}

pub(super) struct Probes {
    control: ProbeControl,
    window: usize,
    phase: Phase,
    members: Members,
    reads: BTreeMap<WorkerProcessId, Read>,
    dispatched: Vec<String>,
}

impl Probes {
    pub(super) fn new(control: ProbeControl) -> Self {
        Self {
            control,
            window: 0,
            phase: Phase::Natural,
            members: Members::new(),
            reads: BTreeMap::new(),
            dispatched: vec![],
        }
    }

    pub(super) fn fail(&self, detail: &str) {
        if let Some(window) = self.control.window()
            && let Err(error) = window.fail(detail)
        {
            tracing::warn!(%error, "Could not publish the memory probe failure");
        }
    }

    pub(super) fn enqueue(
        &mut self,
        id: WorkerProcessId,
        membership: (u64, u64),
    ) -> Arc<OnceLock<Instant>> {
        let started = Arc::new(OnceLock::new());
        self.dispatched.push(id.to_string());
        self.reads.insert(
            id,
            Read {
                membership,
                started: started.clone(),
            },
        );
        started
    }

    // A queued future may never have been polled. Keep that distinct from
    // entering get_memory_info and from publishing its result.
    fn published_reads(
        &mut self,
        members: &Members,
        completed: &BTreeSet<WorkerProcessId>,
        telemetry: &impl RoundObserver,
    ) -> Vec<Value> {
        let mut reads = Vec::new();
        self.reads.retain(|id, read| {
            let invalidated = members.get(id) != Some(&read.membership);
            if !invalidated && !completed.contains(id) {
                return true;
            }
            reads.push(json!({
                "process": id.to_string(), "membership": read.membership, "invalidated": invalidated,
                "started_us": read.started.get().map(|&at| telemetry.time_us(at)),
            }));
            false
        });
        reads
    }

    pub(super) fn advance(
        &mut self,
        sampler: &mut Sampler,
        arbitration: &mut Arbitration<impl RoundObserver>,
        completed: &BTreeSet<WorkerProcessId>,
        runtime: &impl MemoryReader,
        stopped: &watch::Receiver<bool>,
        current: impl Fn() -> bool,
    ) -> Result<bool, String> {
        // Once all windows are consumed only the original observation owner
        // can continue recording the ordinary recovery reads. No new action
        // can be claimed, and a disconnected session cannot suppress a tick.
        let observing_recovery = self.control.window().is_none();
        if (!observing_recovery && !self.control.active()) || !arbitration.telemetry.observing() {
            sampler.dispatch(runtime, stopped, None);
            return Ok(false);
        }
        let members: Members = sampler
            .view
            .nodes
            .iter()
            .map(|(&id, node)| (id, node.member.membership))
            .collect();
        let telemetry = &mut arbitration.telemetry;
        let reads = self.published_reads(&members, completed, telemetry);
        let permit = self.control.poll_step()?;
        if let Some(step) = permit {
            if step == ProbeStep::Drain {
                self.members = members.clone();
            }
            self.phase = Phase::Pending(step);
        }
        if self.phase != Phase::Natural {
            let window = self.control.window().ok_or("memory probe grant ended")?;
            if members != self.members || !current() {
                return Err("memory probe membership changed".into());
            }
            if !telemetry.probe_participants(&window.participants) {
                return Err("memory probe encountered unrelated work".into());
            }
        }

        self.dispatched.clear();
        if self.phase.dispatch(permit) {
            sampler.dispatch(runtime, stopped, Some(self));
        }
        if *stopped.borrow() || (!observing_recovery && !self.control.active()) {
            return Ok(false);
        }
        let unresolved = telemetry.unresolved() || arbitration.target.is_some();
        let ack = self.phase.ready(sampler, unresolved);
        if let Some(step) = ack {
            if !current() || *stopped.borrow() {
                return Err("memory probe interrupted before acknowledgement".into());
            }
            self.control.acknowledge(step)?;
        }
        telemetry.finish_probes(json!({
            "window": self.window, "phase": self.phase.label(),
            "permit": permit.map(name), "ack": ack.map(name),
            "dispatched": self.dispatched, "reads": reads,
            "pending": sampler.pending.len(), "calls": sampler.calls.len(),
            "queued": sampler.completed.len(), "dirty": sampler.dirty,
            "unresolved": unresolved,
            "at_us": telemetry.time_us(Clock::now().into_std()),
        }));
        if let Some(step) = ack {
            if step == ProbeStep::Resume {
                self.window += 1;
                self.phase = Phase::Natural;
                self.members.clear();
            } else {
                self.phase = Phase::Paused;
            }
        }
        Ok(true)
    }
}
