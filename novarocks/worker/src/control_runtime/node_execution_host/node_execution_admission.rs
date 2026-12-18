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

//! The actual CloseExternalAdmission effect owns its once-only physical host
//! invocation. No request, exit role, Work or reply author is manufactured here.
//! Its concrete once-only capture cell is paid for by
//! NODE_EXECUTION_ADMISSION_CLOSE_CAPTURES. The actual original
//! input/batch blocks Scope and parent-fee retirement until completion; the
//! self pin only retains Unknown and supplies no payment or exit authority.

use super::{NodeExecutionHostRecord, TaskIoError, TaskIoHostJob, TaskIoPorts, TaskIoRefusal};
use crate::control_runtime::{
    actors::{WorkerAction, WorkerActor},
    node_execution_ready::NodeExecutionReadyNotice,
    request_endpoint::RequestNotice,
};
use novarocks_control_runtime::actor_turn::{ActorRuntime, EffectTicket};
use novarocks_control_runtime_core::identity::{Generation, ScopeId, WorkId};
use novarocks_execution::runtime::execution_health::{ExecutionExitOrigin, ExecutionHealth};
use novarocks_execution_types::{AbortCause, NodeExecutionRef};
use novarocks_worker_decisions::node_execution::NodeExecutionEffect;
use std::{
    any::Any,
    mem::ManuallyDrop,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex},
};

/// Custody of one actual Core-authored close action. Counts describe handoff
/// of that action's original fanout, never Task completion or physical exit.
pub(in crate::control_runtime::node_execution_host) struct NodeExecutionCloseFanout {
    pub(in crate::control_runtime::node_execution_host) generation: Generation,
    pub(in crate::control_runtime::node_execution_host) reason: Option<AbortCause>,
    pub(in crate::control_runtime::node_execution_host) targets: Option<usize>,
    pub(in crate::control_runtime::node_execution_host) staged: usize,
    pub(in crate::control_runtime::node_execution_host) ticket: Option<EffectTicket<WorkerAction>>,
    pub(in crate::control_runtime::node_execution_host) gate:
        Arc<crate::control_runtime::node_execution_close::NodeExecutionCloseGate>,
}

struct State {
    ticket: Option<ManuallyDrop<EffectTicket<WorkerAction>>>,
    host: Option<ManuallyDrop<Arc<dyn crate::TaskExecutionHost>>>,
    started: bool,
    panic: Option<ManuallyDrop<Box<dyn Any + Send>>>,
}
struct Custody {
    runtime: ActorRuntime<WorkerActor>,
    node_execution: NodeExecutionRef,
    reason: Option<AbortCause>,
    key: (ScopeId, WorkId),
    notice: NodeExecutionReadyNotice,
    request: Option<RequestNotice>,
    health: Arc<ExecutionHealth>,
    state: Mutex<State>,
    // This same finite effect cell retains Unknown on callback/capture panic.
    // It is not a second obligation index or a replacement payment.
    retained: Mutex<Option<Arc<Self>>>,
    gate: Option<Arc<crate::control_runtime::node_execution_close::NodeExecutionCloseGate>>,
}
#[must_use = "The original close effect must execute or retain its real capture"]
pub(crate) struct NodeExecutionAdmissionCloseJob(Arc<Custody>);
impl NodeExecutionAdmissionCloseJob {
    pub(in crate::control_runtime::node_execution_host) fn node_execution(
        &self,
    ) -> NodeExecutionRef {
        self.0.node_execution
    }
    pub(in crate::control_runtime::node_execution_host) fn queue_key(&self) -> (ScopeId, WorkId) {
        self.0.key
    }
    fn notify(&self) {
        if let Some(request) = &self.0.request {
            request.notify();
        }
        self.0.notice.notify();
    }
    fn fail(&self) {
        self.0.health.report_unresolved(
            ExecutionExitOrigin::NodeExecution(self.0.node_execution),
            novarocks_execution_types::failure::FailureFact::new(
                novarocks_execution_types::failure::FailureClass::Invariant,
                crate::failure_reason::WorkerFailureReason::CompletionWorkUnresolved.reason(),
            ),
        );
        self.0.notice.work_failed();
        self.notify();
    }
    pub(in crate::control_runtime::node_execution_host) fn run(self) {
        let host = {
            let mut state = self
                .0
                .state
                .lock()
                .expect("original NodeExecution close capture");
            assert!(
                state.panic.is_none(),
                "an unresolved original close is never retried"
            );
            assert!(!state.started, "original NodeExecution close runs once");
            state.started = true;
            ManuallyDrop::into_inner(state.host.take().expect("same original execution host"))
        };
        tracing::debug!(node_execution = %self.0.node_execution, key = ?self.0.key,
            reason = ?self.0.reason, phase = "host_call_started",
            "Original NodeExecution admission close progress");
        let returned = catch_unwind(AssertUnwindSafe(|| match self.0.reason {
            None => host.close_node_execution_admission(self.0.node_execution),
            Some(_) => host.abort_node_execution_admission(self.0.node_execution),
        }));
        if let Err(payload) = returned {
            let mut state = self
                .0
                .state
                .lock()
                .expect("original NodeExecution close panic");
            state.host = Some(ManuallyDrop::new(host));
            state.panic = Some(ManuallyDrop::new(payload));
            drop(state);
            self.fail();
            return;
        }
        tracing::debug!(node_execution = %self.0.node_execution, key = ?self.0.key,
            phase = "host_call_returned",
            "Original NodeExecution admission close progress");
        // Actual capture destruction is also part of this original effect.
        // The poller never drops the captured Host or an original panic carrier.
        if let Err(payload) = catch_unwind(AssertUnwindSafe(|| drop(host))) {
            self.0
                .state
                .lock()
                .expect("NodeExecution close capture panic")
                .panic = Some(ManuallyDrop::new(payload));
            self.fail();
            return;
        }
        tracing::debug!(node_execution = %self.0.node_execution, key = ?self.0.key,
            phase = "host_capture_disposed",
            "Original NodeExecution admission close progress");
        let ticket = ManuallyDrop::into_inner(
            self.0
                .state
                .lock()
                .expect("original NodeExecution close completion")
                .ticket
                .take()
                .expect("same original close ticket"),
        );
        if let Err(refusal) = self.0.runtime.effect_completed(ticket) {
            use novarocks_control_runtime::actor_turn::ActorTurnError;
            // The in-flight close ticket pins its actor. Losing the live
            // directory or scheduler entry is more than a refused ticket.
            if matches!(
                refusal.error,
                ActorTurnError::UnknownActor | ActorTurnError::Scheduler(_)
            ) {
                novarocks_process_stop::stop(
                    novarocks_process_stop::Category::SharedCorruption,
                    "worker_control",
                    "Lost a live NodeExecution close actor",
                );
            }
            self.0
                .state
                .lock()
                .expect("original refused close completion")
                .ticket = Some(ManuallyDrop::new(refusal.ticket));
            self.fail();
            return;
        }
        if let Some(gate) = &self.0.gate {
            gate.complete();
        }
        tracing::debug!(node_execution = %self.0.node_execution, key = ?self.0.key,
            reason = ?self.0.reason, phase = "effect_completion_recorded",
            gate_completed = ?self.0.gate.as_ref().map(|gate| gate.is_completed()),
            "Original NodeExecution admission close progress");
        self.notify();
        let retained = self
            .0
            .retained
            .lock()
            .expect("actual NodeExecution close exit")
            .take();
        drop(retained);
    }
}
impl NodeExecutionHostRecord {
    pub(in crate::control_runtime::node_execution_host) fn stage_node_execution_admission_close(
        &mut self,
        ticket: EffectTicket<WorkerAction>,
        generation: Generation,
        reason: Option<AbortCause>,
    ) {
        let fanout = &mut self.resources.pending_host_jobs.close_fanout;
        assert!(
            fanout.is_none(),
            "only the first close fences external admission"
        );
        *fanout = Some(NodeExecutionCloseFanout {
            generation,
            reason,
            targets: None,
            staged: 0,
            ticket: Some(ticket),
            gate: Arc::default(),
        });
    }

    pub(in crate::control_runtime::node_execution_host) fn advance_node_execution_admission_closes(
        &mut self,
        ports: &TaskIoPorts,
    ) -> Result<(), TaskIoError> {
        if let Some(fanout) = &mut self.resources.pending_host_jobs.close_fanout {
            let gate = fanout.gate.clone();
            let reason = fanout.reason;
            let ticket = if fanout.targets == Some(fanout.staged) {
                fanout.ticket.take()
            } else {
                None
            };
            if let Some(ticket) = ticket
                && let Err(refusal) = self.handoff_node_execution_admission_close_for_owner(
                    ticket,
                    reason,
                    ports,
                    None,
                    Some(gate),
                )
            {
                self.resources
                    .pending_host_jobs
                    .close_fanout
                    .as_mut()
                    .expect("original close action")
                    .ticket = refusal.ticket;
                return Err(refusal.error);
            }
        }
        Ok(())
    }

    pub(in crate::control_runtime::node_execution_host) fn advance_node_execution_close_notifications(
        &self,
        budget: usize,
    ) -> bool {
        self.resources
            .pending_host_jobs
            .close_fanout
            .as_ref()
            .is_some_and(|fanout| fanout.gate.notify_ready(budget))
    }

    pub(in crate::control_runtime::node_execution_host) fn handoff_failed_node_execution_admission_close(
        &mut self,
        ticket: EffectTicket<WorkerAction>,
        reason: Option<AbortCause>,
        ports: &TaskIoPorts,
        stage: &super::super::failure::ScopePublicationsDrained<'_>,
        gate: Arc<crate::control_runtime::node_execution_close::NodeExecutionCloseGate>,
    ) -> Result<(), TaskIoRefusal> {
        self.handoff_node_execution_admission_close_for_owner(
            ticket,
            reason,
            ports,
            Some(stage),
            Some(gate),
        )
    }

    fn handoff_node_execution_admission_close_for_owner(
        &mut self,
        ticket: EffectTicket<WorkerAction>,
        reason: Option<AbortCause>,
        ports: &TaskIoPorts,
        failed: Option<&super::super::failure::ScopePublicationsDrained<'_>>,
        gate: Option<Arc<crate::control_runtime::node_execution_close::NodeExecutionCloseGate>>,
    ) -> Result<(), TaskIoRefusal> {
        let reject = |error, ticket| TaskIoRefusal {
            error,
            ticket: Some(ticket),
        };
        if !matches!(&ticket.effect,
            WorkerAction::NodeExecution(NodeExecutionEffect::CloseExternalAdmission {node_execution, close, ..})
            if *node_execution == self.identity && close.abort_cause() == reason)
        {
            return Err(reject(TaskIoError::WrongOwner, ticket));
        }
        // The actual failure stage may adopt this already Started close. It
        // preserves the same ticket, capture payment and physical invocation;
        // it does not fabricate a new normal-generation publication.
        let authority = match failed {
            Some(stage) => stage.validate(&self.control_runtime, self.actor),
            None => self.control_runtime.validate_effect_ticket(&ticket),
        };
        if let Err(error) = authority {
            return Err(reject(TaskIoError::ActorTurn(error), ticket));
        }
        let Some(host) = ports.execution.as_ref() else {
            return Err(reject(TaskIoError::MissingExecutionPort, ticket));
        };
        if ports.lifecycle.is_none() {
            return Err(reject(TaskIoError::MissingLifecyclePort, ticket));
        }
        let Some(protocol) = ports.protocol_events.as_ref() else {
            return Err(reject(TaskIoError::MissingExecutionHealth, ticket));
        };
        let owner = Arc::new(Custody {
            runtime: self.control_runtime.clone(),
            node_execution: self.identity,
            reason,
            key: (ticket.descriptor.work.scope, ticket.descriptor.work.work),
            notice: self.ready_notice().clone(),
            request: self.request_notice_for_input(ticket.input),
            health: protocol.execution_health(),
            state: Mutex::new(State {
                ticket: Some(ManuallyDrop::new(ticket)),
                host: Some(ManuallyDrop::new(host.clone())),
                started: false,
                panic: None,
            }),
            retained: Mutex::new(None),
            gate,
        });
        *owner.retained.lock().expect("same original close custody") = Some(owner.clone());
        // Busy retains this same original effect/capture in physical_pending;
        // only a real capacity revision schedules another submission attempt.
        self.queue_task_cleanup(
            TaskIoHostJob::CloseNodeExecutionAdmission(NodeExecutionAdmissionCloseJob(owner)),
            ports,
        )
        .map_err(|error| TaskIoRefusal {
            error,
            ticket: None,
        })
    }
}
