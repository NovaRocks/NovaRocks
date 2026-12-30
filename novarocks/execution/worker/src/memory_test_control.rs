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

//! The original Task owns the monitor. Driver steps only publish their position
//! and return an ordinary dependency wait. Only the monitor posts test growth.
use crate::test_controls::{RpcFaultClaim, RpcTestControls};
use novarocks_dev_controls::memory::{MemoryPoint, Signal, TaskSignals};
use novarocks_execution::{
    exec::{
        chunk::Chunk,
        pipeline::step::{WaitFact, WaitReason},
    },
    runtime::{
        memory_test_control::{Position, RootInputObservation, TaskMemoryControl},
        observable::Observable,
        task::{ExecutionFailure, ExecutionResult},
    },
};
use novarocks_execution_types::TaskIdentity;
use novarocks_functions::RegexpPhase;
use novarocks_memory::MemoryTrackingContext;
use novarocks_resource_api::stop::StopToken;
use std::{
    sync::{Arc, Mutex, OnceLock},
    time::Instant,
};
mod backing;
pub(crate) use backing::RootBackings;
use backing::{Data, Slot};

pub(crate) struct MemoryHold {
    task: TaskIdentity,
    controls: Arc<RpcTestControls>,
    stop: StopToken,
    runtime: tokio::runtime::Handle,
    origin: Instant,
    active: Mutex<Option<Active>>,
}

struct Active {
    position: Position,
    operator: usize,
    gate: Arc<Gate>,
    monitor: tokio::task::JoinHandle<()>,
}

impl Drop for Active {
    fn drop(&mut self) {
        self.monitor.abort();
    }
}

#[derive(Default)]
struct Gate {
    signal: Arc<Observable>,
    /// True only for a requested advance. Teardown also wakes waiters.
    completed: OnceLock<ExecutionResult<bool>>,
}

impl Gate {
    fn finish(&self, result: ExecutionResult<bool>) {
        if self.completed.set(result).is_ok() {
            self.signal.notify_observers();
        }
    }

    fn wait(&self) -> ExecutionResult<Option<WaitFact>> {
        let observed_generation = self.signal.generation();
        if let Some(result) = self.completed.get() {
            result.clone()?;
            return Ok(None);
        }
        Ok(Some(WaitFact {
            observable: Arc::clone(&self.signal),
            observed_generation,
            reason: WaitReason::Dependency,
            deadline: None,
        }))
    }
}

fn invalid(error: impl std::fmt::Display) -> ExecutionFailure {
    novarocks_functions::KernelFailure::InvalidProgram(novarocks_functions::KernelDiagnostic::new(
        &format!("Task memory control: {error}"),
    ))
    .into()
}

impl MemoryHold {
    pub(crate) fn new(
        task: TaskIdentity,
        controls: Arc<RpcTestControls>,
        stop: StopToken,
        runtime: tokio::runtime::Handle,
        origin: Instant,
    ) -> Self {
        Self {
            task,
            controls,
            stop,
            runtime,
            origin,
            active: Mutex::new(None),
        }
    }
}

/// Passive identity and memory route. This can outlive its Task, but has
/// no permission to submit, stop or wait for any Task.
struct Location {
    task: TaskIdentity,
    token: String,
    position: Position,
    operator: usize,
    bytes: u64,
    memory: MemoryTrackingContext,
    origin: Instant,
}

impl Location {
    fn observe(
        &self,
        phase: &str,
        backing: &str,
        backing_bytes: usize,
        sequence: u64,
        extended: bool,
    ) {
        let line = self.snapshot(phase, backing, backing_bytes, sequence, extended);
        eprintln!("{line}");
    }

    fn snapshot(
        &self,
        phase: &str,
        backing: &str,
        backing_bytes: usize,
        sequence: u64,
        extended: bool,
    ) -> String {
        let query = self.memory.query();
        let pool = query.pool();
        let execution = self.task.query_execution_id();
        let restricted = self.memory.is_task_restricted();
        let q = pool.accounted_bytes();
        let f = pool.outstanding_growth_bytes();
        let e = pool.capacity_bytes();
        let task_bytes = self.memory.task_observation().accounted_bytes();
        let pending = self.memory.pending_task_bytes();
        let query_bytes = query.accounted_bytes();
        let query_growth = query.outstanding_growth_bytes();
        let at = self.origin.elapsed().as_nanos();
        format!(
            "{} token={} process={} execution_id={}:{}:{} stage={} task={} operator={} phase={} point={:?} bytes={} q={q} f={f} e={e} query_bytes={query_bytes} query_growth={query_growth} task_bytes={task_bytes} pending={pending} restricted={restricted} backing={backing} backing_bytes={backing_bytes} sequence={sequence} extended={extended} at_ns={}",
            novarocks_observation_markers::TASK_MEMORY_HOLD,
            self.token,
            self.task.worker_process_id(),
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            self.task.stage_id().get(),
            self.task.task_id().get(),
            self.operator,
            phase,
            self.position,
            self.bytes,
            at
        )
    }
}

struct RootObservation {
    location: Arc<Location>,
    gate: Arc<Gate>,
    signals: TaskSignals,
    claim: RpcFaultClaim,
    segment: Option<Arc<Slot>>,
    before: OnceLock<String>,
}

impl RootObservation {
    fn permitted(&self) -> bool {
        matches!(self.gate.completed.get(), Some(Ok(true))) && self.claim.cancellation().is_active()
    }
}

impl RootInputObservation for RootObservation {
    fn wait(&self) -> ExecutionResult<Option<WaitFact>> {
        self.gate.wait()
    }

    fn advancing(&self) {
        if self.permitted() {
            // Record the actual Driver restriction before Segment::window.
            // Publish only if the encoder then completes this turn.
            self.before
                .get_or_init(|| self.location.snapshot("advanced", "none", 0, 0, false));
        }
    }

    fn advanced(&self) -> ExecutionResult<()> {
        if self.permitted()
            && let Some(line) = self.before.get()
        {
            eprintln!("{line}");
            self.signals.publish(Signal::Advanced).map_err(|error| {
                self.claim.retain_failure(&error.to_string());
                invalid(error)
            })?;
        }
        Ok(())
    }

    fn retain_segment(&self) -> bool {
        self.permitted() && self.segment.as_ref().is_some_and(|slot| slot.open())
    }

    fn published(&self, at: Instant, sequence: u64, extended: bool, alias: Option<bytes::Bytes>) {
        if !self.permitted() {
            return;
        }
        if let (Some(slot), Some(bytes)) = (&self.segment, alias) {
            slot.retain(Data::Segment(bytes), &self.location, sequence);
        }
        let location = &self.location;
        let execution = location.task.query_execution_id();
        eprintln!(
            "{} token={} process={} execution_id={}:{}:{} stage={} task={} operator={} phase=published point={:?} sequence={sequence} extended={extended} at_ns={}",
            novarocks_observation_markers::TASK_MEMORY_HOLD,
            location.token,
            location.task.worker_process_id(),
            execution.query_id().high(),
            execution.query_id().low(),
            execution.attempt_id().get(),
            location.task.stage_id().get(),
            location.task.task_id().get(),
            location.operator,
            location.position,
            at.saturating_duration_since(location.origin).as_nanos(),
        );
    }
}

struct Action {
    location: Arc<Location>,
    backing_bytes: usize,
    backing: Option<Arc<Slot>>,
    claim: RpcFaultClaim,
    gate: Arc<Gate>,
    signals: TaskSignals,
    stop: StopToken,
}

impl Action {
    fn observe(&self, phase: &str) {
        let (backing, bytes) = match (self.location.position, phase) {
            (Position::AcceptedRoot(_), "arrived") => ("input", self.backing_bytes),
            _ => ("none", 0),
        };
        self.location.observe(phase, backing, bytes, 0, false);
    }

    async fn run(&self) -> ExecutionResult<()> {
        let mut target = self.location.bytes;
        let mut balance = self.location.memory.growth();
        // Drop before the original balance even on abort. A late observer
        // must distinguish natural Task retirement from premature withdrawal.
        struct Withdrawal<'a>(&'a Action);
        impl Drop for Withdrawal<'_> {
            fn drop(&mut self) {
                if self.0.location.bytes != 0 {
                    self.0.observe("withdrawing");
                }
            }
        }
        let _withdrawal = Withdrawal(self);
        let cancellation = self.claim.cancellation();
        self.claim.record_hit().map_err(invalid)?;
        self.observe("arrived");
        self.signals.publish(Signal::Arrived).map_err(invalid)?;
        // This cadence observes the same private files as wait_for_action_end.
        // Elapsed time never grants permission to post, advance or retire.
        loop {
            if self.stop.is_stopped()
                || !cancellation.is_active()
                || self.claim.action_ended().map_err(invalid)?
            {
                return Ok(());
            }
            if self.location.bytes != 0
                && balance.remaining_bytes() == 0
                && self.signals.received(Signal::Reserve).map_err(invalid)?
            {
                if self.stop.is_stopped() || !cancellation.is_active() {
                    return Ok(());
                }
                if self.location.position == Position::MergeHead {
                    // The granted amount is a ceiling here. Leave the actual
                    // over-limit request to the original driver, after Advance.
                    let query = self.location.memory.query();
                    let used =
                        u64::try_from(query.accounted_bytes().max(0)).expect("nonnegative usage");
                    target = target.min(query.limit_bytes().saturating_sub(used));
                }
                balance.set_bytes(target).map_err(|cause| {
                    ExecutionFailure::growth_refusal(&self.location.memory, cause)
                })?;
                self.observe("reserved");
                self.signals.publish(Signal::Reserved).map_err(invalid)?;
            }
            if self.gate.completed.get().is_none()
                && self.signals.received(Signal::Advance).map_err(invalid)?
            {
                if balance.remaining_bytes() != target {
                    return Err(invalid("advance before reservation"));
                }
                self.gate.finish(Ok(true));
            }
            tokio::select! {
                _ = self.stop.stopped() => return Ok(()),
                _ = cancellation.cancelled() => return Ok(()),
                _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => {},
            }
        }
    }
}

impl Drop for Action {
    fn drop(&mut self) {
        self.gate.finish(Ok(false));
        // A normal Task stop leaves the role's reference intact. A failed
        // control or a closed scope must not require any further request.
        if let Some(slot) = &self.backing
            && (std::thread::panicking() || !self.claim.cancellation().is_active())
        {
            slot.close();
        }
        self.observe("released");
        if let Err(error) = self.signals.publish(Signal::Released) {
            self.claim.retain_failure(&error.to_string());
        }
    }
}

impl TaskMemoryControl for MemoryHold {
    fn before_regexp_flush(
        &self,
        phase: RegexpPhase,
        _offset: usize,
        arrived: &dyn Fn(),
        stopped: &dyn Fn() -> bool,
    ) {
        if self.stop.is_stopped() || stopped() {
            return;
        }
        let point = match phase {
            RegexpPhase::Compile => MemoryPoint::BeforeCompileFlush,
            RegexpPhase::Search | RegexpPhase::Backtrack => MemoryPoint::BeforeSearchFlush,
        };
        let claim = match self.controls.claim_memory(self.task, point) {
            Ok(Some((claim, _))) => claim,
            Ok(None) => return,
            Err(error) => {
                tracing::error!(%error, ?phase, "Regexp hold binding failed");
                return;
            }
        };
        if let Err(error) = claim.record_hit() {
            claim.retain_failure(&error);
            return;
        }
        arrived();
        // Only the synchronous regexp thread may wait here. The original
        // checkpoint following this callback is still the sole refusal owner.
        while !stopped() && claim.cancellation().is_active() {
            match claim.action_ended() {
                Ok(true) => break,
                Err(error) => {
                    claim.retain_failure(&error);
                    break;
                }
                Ok(false) => std::thread::park_timeout(std::time::Duration::from_millis(20)),
            }
        }
    }

    fn reach(
        &self,
        position: Position,
        operator: usize,
        memory: &MemoryTrackingContext,
    ) -> ExecutionResult<Option<WaitFact>> {
        if matches!(position, Position::AcceptedRoot(_)) {
            return Err(invalid("Root holds require the accepted input"));
        }
        match self.start(position, operator, memory, None)? {
            Some((gate, _)) => gate.wait(),
            None => Ok(None),
        }
    }

    fn accepted_root(
        &self,
        input: &Chunk,
        operator: usize,
        memory: &MemoryTrackingContext,
        origin: Instant,
    ) -> ExecutionResult<Option<Arc<dyn RootInputObservation>>> {
        let position = Position::AcceptedRoot(input.len() as u64);
        Ok(self
            .start(position, operator, memory, Some((input, origin)))?
            .and_then(|(_, observer)| observer))
    }
}

type Started = (Arc<Gate>, Option<Arc<dyn RootInputObservation>>);

impl MemoryHold {
    #[expect(
        clippy::disallowed_methods,
        reason = "The selected Task owns and aborts this bounded grant monitor"
    )]
    fn start(
        &self,
        position: Position,
        operator: usize,
        memory: &MemoryTrackingContext,
        root: Option<(&Chunk, Instant)>,
    ) -> ExecutionResult<Option<Started>> {
        let mut active = self
            .active
            .lock()
            .map_err(|_| invalid("Task memory hold lock failed"))?;
        if let Some(current) = active.as_ref() {
            if current.position != position || current.operator != operator {
                return Ok(None);
            }
            return Ok(Some((current.gate.clone(), None)));
        }
        let point = match position {
            Position::MergeHead => MemoryPoint::MergeHead,
            Position::BeforeBlock(_) => MemoryPoint::BeforeBlock,
            Position::AcceptedRoot(_) => MemoryPoint::AcceptedRoot,
            Position::Input(_) => MemoryPoint::Input,
        };
        if self.stop.is_stopped() {
            return Ok(None);
        }
        let Some((claim, bytes)) = self
            .controls
            .claim_memory(self.task, point)
            .map_err(invalid)?
        else {
            return Ok(None);
        };
        let signals =
            TaskSignals::new(claim.root(), &claim.token, claim.backend_index).map_err(invalid)?;
        let gate = Arc::new(Gate::default());
        let location = Arc::new(Location {
            task: self.task,
            token: claim.token.clone(),
            position,
            operator,
            bytes,
            memory: memory.clone(),
            origin: root.map_or(self.origin, |(_, origin)| origin),
        });
        let mut backing_bytes = 0;
        let slot = root.and_then(|_| self.controls.root_backings.get()?.selected(&claim));
        let observer = root.map(|(input, _)| {
            let batch = input.record_batch();
            backing_bytes = backing::payload_bytes(batch);
            if let Some(slot) = slot.as_ref().filter(|slot| slot.input) {
                slot.retain(Data::Input(batch.clone()), &location, 0);
            }
            Arc::new(RootObservation {
                location: location.clone(),
                gate: gate.clone(),
                signals: signals.clone(),
                claim: claim.clone(),
                before: OnceLock::new(),
                segment: slot.clone().filter(|slot| !slot.input),
            }) as Arc<dyn RootInputObservation>
        });
        let action = Action {
            location,
            backing: slot,
            backing_bytes,
            claim,
            gate: gate.clone(),
            signals,
            stop: self.stop.clone(),
        };
        let monitor = self.runtime.spawn(async move {
            if let Err(error) = action.run().await {
                if let Some(slot) = &action.backing {
                    slot.close();
                }
                action.claim.retain_failure(&error.to_string());
                action.gate.finish(Err(error));
            }
        });
        *active = Some(Active {
            position,
            operator,
            gate: gate.clone(),
            monitor,
        });
        Ok(Some((gate, observer)))
    }
}

#[cfg(test)]
mod tests;
