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
    exec::pipeline::step::{WaitFact, WaitReason},
    runtime::{
        memory_test_control::{Position, TaskMemoryControl},
        observable::Observable,
        task::{ExecutionFailure, ExecutionResult},
    },
};
use novarocks_execution_types::TaskIdentity;
use novarocks_memory::MemoryTrackingContext;
use novarocks_resource_api::stop::StopToken;
use std::sync::{Arc, Mutex};

pub(crate) struct MemoryHold {
    task: TaskIdentity,
    controls: Arc<RpcTestControls>,
    stop: StopToken,
    runtime: tokio::runtime::Handle,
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
    completed: std::sync::OnceLock<ExecutionResult<()>>,
}

impl Gate {
    fn finish(&self, result: ExecutionResult<()>) {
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
    ) -> Self {
        Self {
            task,
            controls,
            stop,
            runtime,
            active: Mutex::new(None),
        }
    }
}

struct Action {
    task: TaskIdentity,
    claim: RpcFaultClaim,
    position: Position,
    operator: usize,
    bytes: u64,
    memory: MemoryTrackingContext,
    gate: Arc<Gate>,
    signals: TaskSignals,
    stop: StopToken,
}

impl Action {
    fn observe(&self, phase: &str) {
        let query = self.memory.query();
        let pool = query.pool();
        eprintln!(
            "{} token={} process={} stage={} task={} operator={} phase={} point={:?} bytes={} q={} f={} e={} query_bytes={} query_growth={} task_bytes={} pending={} restricted={}",
            novarocks_observation_markers::TASK_MEMORY_HOLD,
            self.claim.token,
            self.task.worker_process_id(),
            self.task.stage_id().get(),
            self.task.task_id().get(),
            self.operator,
            phase,
            self.position,
            self.bytes,
            pool.accounted_bytes(),
            pool.outstanding_growth_bytes(),
            pool.capacity_bytes(),
            query.accounted_bytes(),
            query.outstanding_growth_bytes(),
            self.memory.task_observation().accounted_bytes(),
            self.memory.pending_task_bytes(),
            self.memory.is_task_restricted()
        );
    }

    async fn run(&self) -> ExecutionResult<()> {
        let mut balance = self.memory.growth();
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
            if self.bytes != 0
                && balance.remaining_bytes() == 0
                && self.signals.received(Signal::Reserve).map_err(invalid)?
            {
                if self.stop.is_stopped() || !cancellation.is_active() {
                    return Ok(());
                }
                balance
                    .set_bytes(self.bytes)
                    .map_err(|cause| ExecutionFailure::growth_refusal(&self.memory, cause))?;
                self.observe("reserved");
                self.signals.publish(Signal::Reserved).map_err(invalid)?;
            }
            if self.gate.completed.get().is_none()
                && self.signals.received(Signal::Advance).map_err(invalid)?
            {
                if balance.remaining_bytes() != self.bytes {
                    return Err(invalid("advance before reservation"));
                }
                self.gate.finish(Ok(()));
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
        self.gate.finish(Ok(()));
        self.observe("released");
        if let Err(error) = self.signals.publish(Signal::Released) {
            self.claim.retain_failure(&error.to_string());
        }
    }
}

impl TaskMemoryControl for MemoryHold {
    fn before_search_flush(&self, _offset: usize, arrived: &dyn Fn(), stopped: &dyn Fn() -> bool) {
        if self.stop.is_stopped() || stopped() {
            return;
        }
        let claim = match self
            .controls
            .claim_memory(self.task, MemoryPoint::BeforeSearchFlush)
        {
            Ok(Some((claim, _))) => claim,
            Ok(None) => return,
            Err(error) => {
                tracing::error!(%error, "Search hold binding failed");
                return;
            }
        };
        if let Err(error) = claim.record_hit() {
            claim.retain_failure(&error);
            return;
        }
        arrived();
        // Only the synchronous search thread may wait here. The original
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

    #[expect(
        clippy::disallowed_methods,
        reason = "The selected Task owns and aborts this bounded grant monitor"
    )]
    fn reach(
        &self,
        position: Position,
        operator: usize,
        memory: &MemoryTrackingContext,
    ) -> ExecutionResult<Option<WaitFact>> {
        let mut active = self
            .active
            .lock()
            .map_err(|_| invalid("Task memory hold lock failed"))?;
        if let Some(current) = active.as_ref() {
            if current.position != position || current.operator != operator {
                return Ok(None);
            }
            return current.gate.wait();
        }
        let point = match position {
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
        let action = Action {
            task: self.task,
            claim,
            position,
            operator,
            bytes,
            memory: memory.clone(),
            gate: gate.clone(),
            signals,
            stop: self.stop.clone(),
        };
        let monitor = self.runtime.spawn(async move {
            if let Err(error) = action.run().await {
                action.claim.retain_failure(&error.to_string());
                action.gate.finish(Err(error));
            }
        });
        let wait = gate.wait();
        *active = Some(Active {
            position,
            operator,
            gate,
            monitor,
        });
        wait
    }
}

#[cfg(test)]
mod tests;
