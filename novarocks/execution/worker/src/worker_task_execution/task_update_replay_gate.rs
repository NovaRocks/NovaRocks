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

//! One declared ACK-loss test owns one finite, exact remote input pause.
//! This never holds terminal publication or reopens a closed input queue.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use novarocks_dev_controls::scope::{ControlCancellation, ProcessBinding};
use novarocks_dev_controls::target_binding::ReplayExit;
use novarocks_execution::connector::SplitQueues;
use novarocks_execution::connector::scan_queue::TestSplitConsumptionGate;
use novarocks_execution_types::{TaskDomainUpdate, TaskIdentity, TaskOperationId, UpdateTask};
use novarocks_resource_api::stop::StopToken;
use novarocks_worker::TestTaskUpdateConsumptionReservation;
use tokio::sync::Notify;

use crate::test_controls::{RpcFaultClaim, RpcTestControls};

type NodeRange = (i32, u64, u64);

#[derive(Debug)]
pub(super) enum ReplayReservationFailure {
    InstalledTaskRequired(TaskIdentity),
    ControlsRequired,
    AlreadyHeld(TaskIdentity),
    LiveControlRequired(TaskIdentity),
    RepeatedRange { node: i32, first: u64, last: u64 },
    NonemptyTerminalAssignmentRequired,
    Queue(novarocks_execution::connector::scan_queue::TestConsumptionGateFailure),
}
impl std::fmt::Display for ReplayReservationFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InstalledTaskRequired(identity) => write!(
                f,
                "controlled replay gate requires actual installed Task {identity}"
            ),
            Self::ControlsRequired => {
                f.write_str("controlled replay gate has no installed backend controls")
            }
            Self::AlreadyHeld(identity) => {
                write!(f, "Task {identity} already has an active exact replay gate")
            }
            Self::LiveControlRequired(identity) => write!(
                f,
                "replay gate has no live control for actual Task {identity}"
            ),
            Self::RepeatedRange { node, first, last } => write!(
                f,
                "replay gate repeats terminal input range {first}..={last} for node {node}"
            ),
            Self::NonemptyTerminalAssignmentRequired => {
                f.write_str("replay gate requires an actual nonempty terminal split assignment")
            }
            Self::Queue(source) => source.fmt(f),
        }
    }
}
impl std::error::Error for ReplayReservationFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Queue(source) => Some(source),
            _ => None,
        }
    }
}
impl novarocks_execution_types::failure::FailureProjection for ReplayReservationFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        let code = match self {
            Self::InstalledTaskRequired(_) => 9630,
            Self::ControlsRequired => 9631,
            Self::AlreadyHeld(_) => 9632,
            Self::LiveControlRequired(_) => 9633,
            Self::RepeatedRange { .. } => 9634,
            Self::NonemptyTerminalAssignmentRequired => 9635,
            Self::Queue(source) => return source.failure_fact(),
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::RPC, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

enum Event {
    Duplicate(NodeRange),
    AcknowledgementDropped,
    CheckLifetime,
    Rollback,
}

struct State {
    claim: Option<RpcFaultClaim>,
    acknowledgement_dropped: bool,
    duplicates: BTreeMap<NodeRange, bool>,
    exit: Option<ReplayExit>,
}

pub(super) struct TaskUpdateReplayGate {
    identity: TaskIdentity,
    operation: TaskOperationId,
    state: Mutex<State>,
    inputs: Vec<Arc<TestSplitConsumptionGate>>,
    control: ControlCancellation,
    task_stop: StopToken,
    released: Arc<Notify>,
    monitor: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl TaskUpdateReplayGate {
    pub(super) fn reserve<S: novarocks_execution::connector::ScheduledSplitFacts>(
        request: &UpdateTask,
        queues: &SplitQueues<S>,
        control: ControlCancellation,
        task_stop: StopToken,
    ) -> Result<Arc<Self>, ReplayReservationFailure> {
        if control.process() != ProcessBinding::Worker(request.identity().worker_process_id())
            || !control.is_active()
            || task_stop.is_stopped()
        {
            return Err(ReplayReservationFailure::LiveControlRequired(
                request.identity(),
            ));
        }
        let mut duplicates = BTreeMap::new();
        let mut inputs: Vec<Arc<TestSplitConsumptionGate>> = Vec::new();
        for domain in request.domains() {
            let TaskDomainUpdate::SplitAssignment(intent) = domain else {
                continue;
            };
            let Some((first, last)) = intent.offer().range().filter(|_| intent.no_more_splits())
            else {
                continue;
            };
            let node = intent.node().get();
            if duplicates
                .insert((node, first.get(), last.get()), false)
                .is_some()
            {
                for gate in &inputs {
                    gate.release();
                }
                return Err(ReplayReservationFailure::RepeatedRange {
                    node,
                    first: first.get(),
                    last: last.get(),
                });
            }
            let Some(queue) = queues.queue(node) else {
                for gate in &inputs {
                    gate.release();
                }
                return Err(ReplayReservationFailure::InstalledTaskRequired(
                    request.identity(),
                ));
            };
            match queue.reserve_test_consumption_gate() {
                Ok(gate) => inputs.push(gate),
                Err(error) => {
                    for gate in &inputs {
                        gate.release();
                    }
                    return Err(ReplayReservationFailure::Queue(error));
                }
            }
        }
        if inputs.is_empty() {
            return Err(ReplayReservationFailure::NonemptyTerminalAssignmentRequired);
        }
        Ok(Arc::new(Self {
            identity: request.identity(),
            operation: request.envelope().operation_id(),
            state: Mutex::new(State {
                claim: None,
                acknowledgement_dropped: false,
                exit: None,
                duplicates,
            }),
            inputs,
            control,
            task_stop,
            released: Arc::new(Notify::new()),
            monitor: Mutex::new(None),
        }))
    }

    pub(super) fn is_held(&self) -> bool {
        self.state
            .lock()
            .expect("replay gate state lock")
            .exit
            .is_none()
            && self.inputs.iter().all(|input| input.is_held())
    }

    fn activate(self: &Arc<Self>, claim: RpcFaultClaim) -> Result<(), String> {
        if claim.execution_id != self.identity.query_execution_id()
            || claim.process_id != self.identity.worker_process_id()
            || !claim.requires_replay_barrier()
            || !self.control.is_active()
            || self.task_stop.is_stopped()
            || claim.action_ended()?
        {
            return Err(
                "replay gate activation does not match a live accepted ACK-drop claim".into(),
            );
        }
        let mut state = self.state.lock().expect("replay gate state lock");
        if state.claim.is_some()
            || state.exit.is_some()
            || !self.inputs.iter().all(|input| input.is_held())
        {
            return Err("reserved replay input ended before actual ACK-drop activation".into());
        }
        // A concurrent duplicate is retained, but activation precedes both
        // publication of the hit and the actual loss of the acknowledgement.
        state.claim = Some(claim);
        Ok(())
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "The authorized development replay gate owns its watcher; see ADR-0218."
    )]
    fn watch(self: &Arc<Self>, runtime: &tokio::runtime::Handle) {
        let weak = Arc::downgrade(self);
        let control = self.control.clone();
        let released = Arc::clone(&self.released);
        let mut task_stopped = self.task_stop.stopped();
        // The owned task uses the original control deadline/EOF. The cadence
        // only checks action retirement; it grants no additional lifetime.
        let monitor = runtime.spawn(async move {
            let mut retirement = tokio::time::interval(Duration::from_millis(20));
            loop {
                tokio::select! {
                    _ = released.notified() => break,
                    _ = control.cancelled() => {},
                    _ = &mut task_stopped => {},
                    _ = retirement.tick() => {},
                }
                let Some(gate) = weak.upgrade() else {
                    break;
                };
                if gate.advance(Event::CheckLifetime) {
                    break;
                }
            }
        });
        *self.monitor.lock().expect("replay gate monitor lock") = Some(monitor);
    }

    pub(super) fn observe_duplicate(
        &self,
        identity: TaskIdentity,
        operation: TaskOperationId,
        node: i32,
        first: u64,
        last: u64,
    ) {
        if identity != self.identity || operation != self.operation {
            return;
        }
        self.advance(Event::Duplicate((node, first, last)));
    }

    // The first transition owns both the wakeup and the reason. A duplicate
    // may be complete before the RPC has even claimed the action.
    fn advance(&self, event: Event) -> bool {
        let mut state = self.state.lock().expect("replay gate state lock");
        if state.exit.is_some() {
            return true;
        }
        match event {
            Event::Duplicate(range) => {
                let Some(observed) = state.duplicates.get_mut(&range) else {
                    return false;
                };
                *observed = true;
            }
            Event::AcknowledgementDropped => state.acknowledgement_dropped = true,
            Event::CheckLifetime | Event::Rollback => {}
        }
        let reason = if self.task_stop.is_stopped() {
            ReplayExit::TaskStopped
        } else if !self.control.is_active() {
            ReplayExit::AuthorizationEnded
        } else if self.inputs.iter().any(|input| !input.is_held()) {
            ReplayExit::Closed
        } else if state.claim.as_ref().is_some_and(|claim| {
            claim
                .action_ended()
                .inspect_err(|error| claim.retain_failure(error))
                .unwrap_or(true)
        }) {
            ReplayExit::ActionEnded
        } else if matches!(event, Event::Rollback) {
            ReplayExit::RolledBack
        } else if state.acknowledgement_dropped
            && state.claim.is_some()
            && state.duplicates.values().all(|observed| *observed)
        {
            ReplayExit::Matched
        } else {
            return false;
        };
        state.exit = Some(reason);
        let claim = state.claim.take();
        drop(state);
        for input in &self.inputs {
            input.release();
        }
        self.released.notify_one();
        if let Some(claim) = claim {
            // Publication failures are retained by the original role session.
            let _ = claim.record_replay_exit(reason);
        }
        true
    }
}

impl Drop for TaskUpdateReplayGate {
    fn drop(&mut self) {
        self.advance(Event::Rollback);
        if let Some(monitor) = self
            .monitor
            .get_mut()
            .unwrap_or_else(|error| error.into_inner())
            .take()
        {
            monitor.abort();
        }
    }
}

pub(super) struct ReplayReservation {
    gate: Arc<TaskUpdateReplayGate>,
    controls: Arc<RpcTestControls>,
    transferred: bool,
}
impl ReplayReservation {
    pub(super) fn new(
        gate: Arc<TaskUpdateReplayGate>,
        controls: Arc<RpcTestControls>,
        runtime: tokio::runtime::Handle,
    ) -> Self {
        // The original deadline also bounds the pre-acceptance reservation.
        gate.watch(&runtime);
        Self {
            gate,
            controls,
            transferred: false,
        }
    }
}
impl TestTaskUpdateConsumptionReservation for ReplayReservation {
    fn activate(&mut self) -> Result<(), String> {
        let claim = self
            .controls
            .claimed_task_update_replay(self.gate.identity)?;
        self.gate.activate(claim)?;
        Ok(())
    }
    fn acknowledgement_dropped(&mut self) {
        self.transferred = true;
        self.gate.advance(Event::AcknowledgementDropped);
    }
}
impl Drop for ReplayReservation {
    fn drop(&mut self) {
        // Every refused/nonaccepted/unknown local outcome rolls back. Only
        // the actual accepted ACK-drop activation transfers custody to task.
        if !self.transferred {
            self.gate.advance(Event::Rollback);
        }
    }
}

#[cfg(test)]
mod tests;
