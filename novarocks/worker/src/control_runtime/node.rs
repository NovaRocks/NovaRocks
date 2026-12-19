// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Fixed Worker host composition on the common actor pollers. The same
//! original Root and per-NodeExecution owners consume their committed effects;
//! foreign calls remain in the admitted physical host executors.

use super::{
    actors::{WorkerAction, WorkerActor},
    control_request::{ControlRequestHandle, ControlRequestReady},
    establish_executors::EstablishExecutorHandles,
    node_execution_executors::NodeExecutionExecutorHandles,
    node_execution_host::{NodeExecutionHostBinding, NodeExecutionHostRecord, TaskIoPorts},
    process_control::{ControlHostCell, ProcessControlOwner},
    service::NodeExecutionDirectory,
};
use crate::{
    NodeExecutionHostFactory, WorkerDrainState, WorkerServingState,
    control_admission::AdmissionStorage, control_runtime_policy::ControlRuntimePolicy,
};
use novarocks_control_runtime::{
    actor_turn::{
        ActorHostTurn, ActorRegistration, ActorRuntime, Clock, PollerObservation, PollerPool,
    },
    publication::PublishedSnapshot,
};
use novarocks_control_runtime_core::identity::{ActorId, Generation, ReservationId, Tick};
use novarocks_execution_types::{NodeExecutionRef, NodeExecutionState, TaskOperationId};
use novarocks_worker_decisions::{
    control::{ControlEffect, ControlInput},
    node_execution::{NodeExecutionConfig, NodeExecutionCore},
    retention::MonotonicInstant,
};
use std::{
    any::Any,
    collections::{BTreeMap, VecDeque},
    num::NonZeroU64,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};

/// Explicit process identity input. Numeric equality is never registration
/// authority; every handoff still validates its actual runtime registration.
pub(crate) struct NodeActorIds(AtomicU64);
impl NodeActorIds {
    pub(crate) fn new(first: NonZeroU64) -> Self {
        Self(AtomicU64::new(first.get()))
    }
    fn next(&self) -> ActorId {
        let id = self
            .0
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .unwrap_or_else(|_| std::process::abort());
        ActorId::new(id).expect("nonzero explicit actor identity")
    }
}
struct NodeTaskNotice(super::node_execution_ready::NodeExecutionReadyNotice);
impl crate::task_port::TaskPendingNotice for NodeTaskNotice {
    fn node_execution_failed(&self) {
        self.0.work_failed();
    }
    fn pending(&self) {
        self.0.notify();
    }
}
pub(crate) struct NodeExecutionHostConfig {
    pub core: NodeExecutionConfig,
    pub policy: ControlRuntimePolicy,
    pub storage: AdmissionStorage,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct NodeExecutionRoute {
    pub state: NodeExecutionState,
    pub generation: Generation,
}
/// The actual neutral route cell and, after physical child removal, its
/// original remaining parent owner. There is one row per elected NodeExecution.
struct NodeExecutionRow {
    reservation: ReservationId,
    route: PublishedSnapshot<NodeExecutionRoute>,
    removed: Option<NodeExecutionHostRecord>,
    retire_requested: bool,
}
#[derive(Default)]
struct NodeExecutionRows {
    node_executions: BTreeMap<NodeExecutionRef, NodeExecutionRow>,
    reservations: BTreeMap<ReservationId, NodeExecutionRef>,
    removed_ready: VecDeque<NodeExecutionRef>,
}
pub(crate) enum NodeTaskReadHandle {
    Live(
        super::node_execution_host::TaskRequestHandle,
        Option<Arc<super::task_read_payload::TaskReadPayloadShared>>,
    ),
    Sealed(super::node_execution_host::NodeExecutionRequestHandle),
}
pub(crate) enum NodeCancelHandle {
    Task(super::node_execution_host::TaskRequestHandle),
    NodeExecution(super::node_execution_host::NodeExecutionRequestHandle),
    Refused(novarocks_worker_decisions::node_execution::TaskControlRefusal),
}
pub(crate) enum NodeCreateHandle {
    NodeExecution(super::node_execution_host::NodeExecutionRequestHandle),
    BeforeNodeExecution(ControlRequestHandle),
    MissingCatalogMetadata,
}

/// A refusal owns the original uncompleted ticket/captures. Returning this
/// value cannot acknowledge an action, close an author or release its charge.
#[must_use = "Retain the original refused operation and its actual resources"]
pub(crate) struct NodeHostRefusal {
    pub operation: &'static str,
    original: Box<dyn Any + Send>,
}
impl std::fmt::Debug for NodeHostRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("NodeHostRefusal");
        debug.field("operation", &self.operation);
        if let Some((_, original)) = self
            .original
            .downcast_ref::<(ActorHostTurn<WorkerActor>, NodeHostRefusal)>()
        {
            debug.field("cause", original);
        }
        if let Some((error, ticket)) = self.original.downcast_ref::<(
            super::effect_dispatch::DispatchError,
            novarocks_control_runtime::actor_turn::EffectTicket<WorkerAction>,
        )>() {
            // Original dispatch facts only; never format the effect payload.
            debug
                .field("error", error)
                .field("actor", &ticket.actor)
                .field("input", &ticket.input)
                .field("descriptor", &ticket.descriptor);
        }
        if let Some(error) = self
            .original
            .downcast_ref::<super::effect_dispatch::DispatchError>()
        {
            debug.field("error", error);
        }
        if let Some(error) = self
            .original
            .downcast_ref::<super::process_control::ControlRequestAdvanceError>()
        {
            // Only closed runtime, route and source-phase facts are present.
            // This does not format the original request, host or rich source.
            debug.field("error", error);
        }
        if let Some((refusal, ticket)) = self.original.downcast_ref::<(
            super::node_execution_removal::NodeExecutionRemovalRefusal,
            novarocks_control_runtime::actor_turn::EffectTicket<WorkerAction>,
        )>() {
            debug
                .field("error", &refusal.error)
                .field("retains_partial", &refusal.partial.is_some())
                .field("actor", &ticket.actor)
                .field("input", &ticket.input);
        }
        if let Some((error, turn)) = self.original.downcast_ref::<(
            super::node_execution_host::NodeExecutionIoHandoffError,
            ActorHostTurn<WorkerActor>,
        )>() {
            // This enum contains only typed runtime/owner error metadata.
            // No retained payload, Task source or host Debug is formatted.
            debug.field("actor", &turn.actor()).field("error", error);
        }
        debug.finish_non_exhaustive()
    }
}
impl NodeHostRefusal {
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn root_work_scope_closed(&self) -> bool {
        use super::control_request::{ControlRequestAdmissionRefusal, ControlRequestError};
        use novarocks_control_runtime::transaction::RuntimeError;
        use novarocks_control_runtime_core::{capacity::CapacityError, scope::ScopeError};

        self.original
            .downcast_ref::<(
                ControlRequestAdmissionRefusal,
                novarocks_execution_types::NodeExecutionCreationHeader,
            )>()
            .is_some_and(|(admission, _)| {
                admission.partial.is_none()
                    && matches!(
                        &admission.error,
                        ControlRequestError::Runtime(
                            RuntimeError::Scope(ScopeError::Closed)
                                | RuntimeError::Capacity(CapacityError::Scope(ScopeError::Closed))
                        )
                    )
            })
    }

    fn new<T: Any + Send>(operation: &'static str, original: T) -> Self {
        Self {
            operation,
            original: Box::new(original),
        }
    }
}
/// The original pre-R admission error after its rich input and runtime
/// responsibility have moved to the existing paid Root cleanup owner.
/// This value contains no opaque capture, partial R or ingress responsibility.
#[derive(Debug)]
pub(crate) struct NeutralNodeRequestRefusal {
    operation: &'static str,
    _original_error: super::node_execution_host::requests::NodeExecutionRequestError,
}
impl NeutralNodeRequestRefusal {
    pub(crate) fn stage(&self) -> &'static str {
        self.operation
    }
    #[cfg(test)]
    pub(crate) fn into_original_for_test(self) -> NodeHostRefusal {
        NodeHostRefusal::new(
            self.operation,
            super::node_execution_host::requests::NodeExecutionRequestAdmissionRefusal {
                error: self._original_error,
                partial: None,
            },
        )
    }
}
/// A supported control submission can be refused before it owns any R.
/// Actor turn invariants retain their complete original custody separately.
#[derive(Debug)]
pub(crate) enum NodeRequestRefusal {
    OwnerFailed,
    Neutral(NeutralNodeRequestRefusal),
    Invariant(NodeHostRefusal),
}
impl From<NodeHostRefusal> for NodeRequestRefusal {
    fn from(original: NodeHostRefusal) -> Self {
        Self::Invariant(original)
    }
}
#[derive(Debug, Default)]
pub(crate) struct NodeHostProgress {
    pub root_effects: usize,
    pub runnable: bool,
}

/// There is no user callback table and no second host scheduler. Root's cell
/// is released before any per-NodeExecution lock or actual host submission is taken.
pub(crate) struct WorkerNodeHost {
    clock: Arc<dyn Clock>,
    runtime: ActorRuntime<WorkerActor>,
    root_registration: ActorRegistration,
    control: ControlHostCell,
    metrics_ledger: novarocks_control_runtime::transaction::RuntimeLedger,
    preparation_usage: Arc<super::node_metrics::PreparationUsage>,
    poller_observation: OnceLock<PollerObservation>,
    #[cfg(novarocks_dev_controls)]
    pub(super) panic_requested: std::sync::atomic::AtomicBool,
    root_ready_scan: AtomicUsize,
    serving: Arc<WorkerDrainState>,
    directory: NodeExecutionDirectory,
    requests: ControlRequestReady,
    node_executions: NodeExecutionExecutorHandles,
    tasks: TaskIoPorts,
    establish: EstablishExecutorHandles,
    factory: Arc<dyn NodeExecutionHostFactory>,
    config: NodeExecutionHostConfig,
    actor_ids: NodeActorIds,
    rows: Mutex<NodeExecutionRows>,
}
impl WorkerNodeHost {
    pub(super) fn handoff_blocked(&self, source: super::request_ready::handoff::Source) -> bool {
        use super::request_ready::handoff::Source;
        if !self.requests.blocked(source) || self.serving.is_draining() {
            return false;
        }
        match source {
            Source::HeaderRead => self.establish.readers_open(),
            Source::HeaderCleanup | Source::ProcessRejection => self.establish.cleanup_open(),
            Source::Create | Source::Update | Source::RejectedUpdate => {
                self.tasks.intake_open()
                    && self
                        .tasks
                        .lifecycle
                        .as_ref()
                        .is_some_and(|pool| pool.accepting())
            }
        }
    }
    #[cfg(test)]
    pub(crate) fn set_status_handoff_hold_for_test(
        &self,
        node_execution: NodeExecutionRef,
        task: Option<novarocks_execution_types::TaskIdentity>,
    ) -> Option<()> {
        if let Some(task) = task {
            task.verify_node_execution(node_execution).ok()?;
        }
        let address = self.directory.node_execution(node_execution)?;
        address.lock()?.set_status_handoff_hold_for_test(task);
        Some(())
    }

    #[cfg(test)]
    pub(crate) fn status_publication_for_test(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Option<(bool, Option<u64>)> {
        let address = self.directory.node_execution(node_execution)?;
        let host = address.lock()?;
        Some(host.status_publication_for_test())
    }
    #[cfg(test)]
    pub(crate) fn hold_normal_retire_handoff_for_test(
        &self,
        node_execution: NodeExecutionRef,
        task: novarocks_execution_types::TaskIdentity,
    ) -> bool {
        if task.verify_node_execution(node_execution).is_err() {
            return false;
        }
        let Some(address) = self.directory.node_execution(node_execution) else {
            return false;
        };
        let Some(mut host) = address.lock() else {
            return false;
        };
        host.hold_normal_retire_handoff_for_test(task)
    }
    #[cfg(test)]
    pub(crate) fn release_normal_retire_handoff_for_test(
        &self,
        node_execution: NodeExecutionRef,
        task: novarocks_execution_types::TaskIdentity,
    ) -> bool {
        if task.verify_node_execution(node_execution).is_err() {
            return false;
        }
        let Some(address) = self.directory.node_execution(node_execution) else {
            return false;
        };
        let Some(mut host) = address.lock() else {
            return false;
        };
        host.release_normal_retire_handoff_for_test(task)
    }
    #[cfg(test)]
    pub(crate) fn finalized_task_closing_for_test(
        &self,
        node_execution: NodeExecutionRef,
        task: novarocks_execution_types::TaskIdentity,
    ) -> Option<super::node_execution_host::task_io::FinalizedTaskClosingForTest> {
        task.verify_node_execution(node_execution).ok()?;
        let address = self.directory.node_execution(node_execution)?;
        let mut host = address.lock()?;
        host.finalized_task_closing_for_test(task)
    }
    #[cfg(test)]
    pub(crate) fn closing_task_retirement_for_test(
        &self,
        node_execution: NodeExecutionRef,
        task: novarocks_execution_types::TaskIdentity,
    ) -> Option<(
        novarocks_worker_decisions::creation::PayloadId,
        Generation,
        bool,
        bool,
        bool,
        bool,
    )> {
        task.verify_node_execution(node_execution).ok()?;
        let address = self.directory.node_execution(node_execution)?;
        let mut host = address.lock()?;
        host.closing_task_retirement_for_test(task)
    }
    #[cfg(test)]
    pub(crate) fn task_domain_refusal_is_closed_for_test(
        &self,
        task: novarocks_execution_types::TaskIdentity,
        refusal: &NodeHostRefusal,
    ) -> bool {
        use super::node_execution_host::requests::{
            NodeExecutionRequestAdmissionRefusal, NodeExecutionRequestError,
        };
        let Some((admission, request, _)) = refusal.original.downcast_ref::<(
            NodeExecutionRequestAdmissionRefusal,
            novarocks_execution_types::UpdateTask,
            super::node_api::WorkerIngressResponsibility,
        )>() else {
            return false;
        };
        refusal.operation == "Task domain original R admission"
            && request.identity() == task
            && admission.partial.is_none()
            && matches!(
                admission.error,
                NodeExecutionRequestError::Causal(
                    super::causal::CausalError::RequestAdmissionClosed
                )
            )
    }
    #[cfg(test)]
    pub(crate) fn retired_task_contract_for_test(
        &self,
        node_execution: NodeExecutionRef,
        task: novarocks_execution_types::TaskIdentity,
    ) -> Option<(bool, bool)> {
        let address = self.directory.node_execution(node_execution)?;
        let mut host = address.lock()?;
        Some((host.task(task).is_some(), host.has_retired_task_read(task)))
    }
    #[cfg(test)]
    pub(crate) fn ordinary_node_execution_admission_closed_for_test(
        &self,
        node_execution: NodeExecutionRef,
    ) -> bool {
        let Some(address) = self.directory.node_execution(node_execution) else {
            return false;
        };
        let Some(host) = address.lock() else {
            return false;
        };
        self.runtime
            .snapshot(host.actor())
            .is_ok_and(|snapshot| !snapshot.failed && !snapshot.external_open)
    }
    #[cfg(test)]
    pub(crate) fn closed_node_execution_domain_refusal_for_test(
        &self,
        node_execution: NodeExecutionRef,
        operation: novarocks_execution_types::TaskOperationId,
        refusal: &NodeHostRefusal,
    ) -> Option<bool> {
        use super::node_execution_host::requests::{
            NodeExecutionRequestAdmissionRefusal, NodeExecutionRequestError,
        };
        if refusal.operation != "NodeExecution domain original R admission" {
            return None;
        }
        let closed = |admission: &NodeExecutionRequestAdmissionRefusal| {
            admission.partial.is_none()
                && matches!(admission.error, NodeExecutionRequestError::AdmissionClosed)
        };
        if let Some((admission, request, _)) = refusal.original.downcast_ref::<(
            NodeExecutionRequestAdmissionRefusal,
            novarocks_execution_types::AdvanceNodeExecutionDomain,
            super::node_api::WorkerIngressResponsibility,
        )>() {
            return (closed(admission)
                && request.node_execution() == node_execution
                && request.envelope().operation_id() == operation)
                .then_some(true);
        }
        refusal
            .original
            .downcast_ref::<NodeExecutionRequestAdmissionRefusal>()
            .filter(|admission| closed(admission))
            .map(|_| false)
    }
    #[cfg(test)]
    pub(crate) fn dispose_closed_node_execution_domain_refusal_for_test(
        &self,
        node_execution: NodeExecutionRef,
        operation: novarocks_execution_types::TaskOperationId,
        refusal: NodeHostRefusal,
    ) -> Result<(), NodeHostRefusal> {
        use super::node_execution_host::requests::NodeExecutionRequestAdmissionRefusal;
        use super::process_control::rejected_ingress::RejectedIngressPayload;
        let Some(has_original) =
            self.closed_node_execution_domain_refusal_for_test(node_execution, operation, &refusal)
        else {
            return Err(refusal);
        };
        let NodeHostRefusal {
            operation: stage,
            original,
        } = refusal;
        if !has_original {
            let neutral = original
                .downcast::<NodeExecutionRequestAdmissionRefusal>()
                .unwrap_or_else(|_| unreachable!("the inspected original neutral refusal"));
            drop(neutral);
            return Ok(());
        }
        let (admission, request, ingress) = *original
            .downcast::<(
                NodeExecutionRequestAdmissionRefusal,
                novarocks_execution_types::AdvanceNodeExecutionDomain,
                super::node_api::WorkerIngressResponsibility,
            )>()
            .unwrap_or_else(|_| unreachable!("the inspected original rich refusal"));
        match self.control.lock().adopt_rejected_ingress(
            node_execution,
            RejectedIngressPayload::NodeExecutionDomain(request),
            ingress,
        ) {
            Ok(()) => Ok(()),
            Err(original) => Err(NodeHostRefusal::new(stage, (admission, original))),
        }
    }
    /// Return a pre-R fixture refusal to the existing original Root disposal
    /// owner. The test must observe real cleanup before asserting its mismatch.
    #[cfg(test)]
    pub(crate) fn dispose_task_domain_refusal_for_test(
        &self,
        node_execution: NodeExecutionRef,
        refusal: NodeHostRefusal,
    ) -> Result<(), NodeHostRefusal> {
        use super::node_api::WorkerIngressResponsibility;
        use super::node_execution_host::requests::NodeExecutionRequestAdmissionRefusal;
        use super::process_control::rejected_ingress::RejectedIngressPayload;
        use novarocks_execution_types::UpdateTask;
        if refusal.operation != "Task domain original R admission" {
            return Err(refusal);
        }
        let NodeHostRefusal {
            operation,
            original,
        } = refusal;
        let original = match original.downcast::<(
            NodeExecutionRequestAdmissionRefusal,
            UpdateTask,
            WorkerIngressResponsibility,
        )>() {
            Ok(original) => *original,
            Err(original) => {
                return Err(NodeHostRefusal {
                    operation,
                    original,
                });
            }
        };
        let (admission, request, ingress) = original;
        if admission.partial.is_some()
            || request
                .identity()
                .verify_node_execution(node_execution)
                .is_err()
        {
            return Err(NodeHostRefusal::new(
                operation,
                (admission, request, ingress),
            ));
        }
        match self.control.lock().adopt_rejected_ingress(
            node_execution,
            RejectedIngressPayload::TaskDomain(request),
            ingress,
        ) {
            Ok(()) => Ok(()),
            Err(original) => Err(NodeHostRefusal::new(operation, (admission, original))),
        }
    }
    #[cfg(test)]
    pub(crate) fn registered_requests_for_test(&self) -> usize {
        self.requests.registered()
    }
    #[cfg(test)]
    pub(crate) fn original_request_inventory_for_test(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Option<Vec<String>> {
        let address = self.directory.node_execution(node_execution)?;
        let host = address.lock()?;
        Some(host.original_request_inventory_for_test())
    }
    #[cfg(test)]
    pub(crate) fn original_task_request_for_test(
        &self,
        node_execution: NodeExecutionRef,
        work: novarocks_control_runtime_core::identity::ScopedWorkRef,
    ) -> Option<(
        crate::control_runtime::request_endpoint::RequestBinding,
        novarocks_execution_types::TaskIdentity,
        bool,
        bool,
    )> {
        let address = self.directory.node_execution(node_execution)?;
        let host = address.lock()?;
        host.original_task_request_for_test(work)
    }
    /// RPC sources share the same checked process identity origin as Contexts
    /// and Tasks. This number is a routing address, never admission authority.
    pub(crate) fn next_source(&self) -> ActorId {
        self.actor_ids.next()
    }

    pub(crate) fn next_payload(&self) -> novarocks_worker_decisions::creation::PayloadId {
        novarocks_worker_decisions::creation::PayloadId(self.actor_ids.next().get())
    }

    pub(crate) fn task_node_execution(
        &self,
        task: novarocks_execution_types::TaskIdentity,
    ) -> Option<NodeExecutionRef> {
        self.directory.task_node_execution(task)
    }

    pub(crate) fn final_node_execution_read(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Option<(
        super::lifecycle_read::FinalNodeExecutionRead,
        super::lifecycle_read::FinalInfoExpiry,
    )> {
        let address = self.directory.node_execution(node_execution)?;
        let host = address.lock()?;
        Some((host.final_info.subscribe(), host.final_info_expiry.clone()))
    }

    #[cfg(novarocks_dev_controls)]
    pub(crate) fn live_task_execution_control_for_test(
        &self,
        identity: novarocks_execution_types::TaskIdentity,
    ) -> Option<Arc<novarocks_execution::runtime::task_control::TaskExecutionControl>> {
        let node_execution = self.directory.task_node_execution(identity)?;
        let address = self.directory.node_execution(node_execution)?;
        let mut host = address.lock()?;
        let owner = host.task(identity)?;
        if !owner.request_admission_open() {
            return None;
        }
        Some(Arc::new(
            novarocks_execution::runtime::task_control::TaskExecutionControl::for_test(
                identity,
                owner.port().execution_port(),
                novarocks_execution_types::TaskFailurePhase::Execution,
            )
            .expect("same original held Task execution view"),
        ))
    }

    pub(crate) fn submit_task_read(
        &self,
        node_execution: NodeExecutionRef,
        operation: TaskOperationId,
        deadline: MonotonicInstant,
        command: novarocks_worker_decisions::node_execution::NodeExecutionCommand,
    ) -> Result<NodeTaskReadHandle, NodeHostRefusal> {
        use novarocks_worker_decisions::node_execution::NodeExecutionCommand;
        if !matches!(
            &command,
            NodeExecutionCommand::GetFinalInfo { .. }
                | NodeExecutionCommand::GetDynamicFilters { .. }
        ) {
            return Err(NodeHostRefusal::new("Task read command identity", command));
        }
        let task = command.task().expect("actual read command Task");
        if task.verify_node_execution(node_execution).is_err() {
            return Err(NodeHostRefusal::new(
                "Task read NodeExecution identity",
                command,
            ));
        }
        let Some(address) = self.directory.node_execution(node_execution) else {
            return Err(NodeHostRefusal::new(
                "Task read NodeExecution address",
                command,
            ));
        };
        let Some(mut host) = address.lock() else {
            return Err(NodeHostRefusal::new(
                "Task read NodeExecution owner",
                command,
            ));
        };
        let awaiting_seal = host.task_read_awaits_seal(task);
        if host.has_retired_task_read(task) || awaiting_seal {
            let (work, handle) = host
                .admit_request(
                    &self.requests,
                    self.next_source(),
                    novarocks_control_runtime_core::mailbox::InputClass::Control,
                    operation,
                    deadline,
                )
                .map_err(|original| {
                    NodeHostRefusal::new("Task sealed read R admission", original)
                })?;
            let submission = if awaiting_seal {
                host.submit_deferred_task_read(work, command)
            } else {
                host.submit_retired_task_command(work, command)
            };
            match submission {
                Ok(()) => Ok(NodeTaskReadHandle::Sealed(handle)),
                Err(original) => Err(NodeHostRefusal::new(
                    "Task sealed read original handoff",
                    (original, handle),
                )),
            }
        } else {
            // No inferred retirement: this still requires the live original
            // Task's actual source/cut and its whole funding transfer.
            let (work, handle) = host
                .admit_task_request(
                    &self.requests,
                    task,
                    novarocks_control_runtime_core::mailbox::InputClass::Control,
                    operation,
                    deadline,
                )
                .map_err(|original| {
                    NodeHostRefusal::new("Task causal read R admission", original)
                })?;
            let read_payload = if matches!(&command, NodeExecutionCommand::GetDynamicFilters { .. })
            {
                Some(
                    host.attach_dynamic_filter_read(work, task)
                        .map_err(|original| {
                            NodeHostRefusal::new("Task RF original R read cell", original)
                        })?,
                )
            } else {
                None
            };
            match host.submit_request(work, command) {
                Ok(()) => Ok(NodeTaskReadHandle::Live(handle, read_payload)),
                Err(original) => Err(NodeHostRefusal::new(
                    "Task causal read original handoff",
                    (original, handle),
                )),
            }
        }
    }

    fn reject_failed_ingress(
        &self,
        node_execution: NodeExecutionRef,
        payload: super::process_control::rejected_ingress::RejectedIngressPayload,
        ingress: super::node_api::WorkerIngressResponsibility,
    ) -> NodeRequestRefusal {
        // The caller releases its NodeExecution guard before this Root handoff.
        // Only the admitted original payload and runtime responsibility move;
        // no Root RPC, reply cell, or second R is created.
        match self
            .control
            .lock()
            .adopt_rejected_ingress(node_execution, payload, ingress)
        {
            Ok(()) => NodeRequestRefusal::OwnerFailed,
            Err(original) => {
                NodeHostRefusal::new("failed ingress original disposal handoff", original).into()
            }
        }
    }
    fn refuse_closed_ingress(
        &self,
        node_execution: NodeExecutionRef,
        stage: &'static str,
        admission: super::node_execution_host::requests::NodeExecutionRequestAdmissionRefusal,
        payload: super::process_control::rejected_ingress::RejectedIngressPayload,
        ingress: super::node_api::WorkerIngressResponsibility,
    ) -> NodeRequestRefusal {
        use super::node_execution_host::requests::NodeExecutionRequestError;
        // No NodeExecution R exists on this exact permission refusal. Do not revive
        // admission or project OwnerFailed: only the paid process cleanup
        // adopts the original rich input and runtime arrival responsibility.
        if admission.partial.is_some()
            || !matches!(admission.error, NodeExecutionRequestError::AdmissionClosed)
        {
            return NodeHostRefusal::new(stage, (admission, payload, ingress)).into();
        }
        // Every caller has released its NodeExecution guard before the Root handoff.
        let handoff = self
            .control
            .lock()
            .adopt_rejected_ingress(node_execution, payload, ingress);
        match handoff {
            Ok(()) => NodeRequestRefusal::Neutral(NeutralNodeRequestRefusal {
                operation: stage,
                _original_error: admission.error,
            }),
            Err(original) => NodeHostRefusal::new(stage, (admission, original)).into(),
        }
    }
    fn reject_failed_admission_partial(
        host: &mut super::node_execution_host::NodeExecutionHostRecord,
        admission: super::node_execution_host::requests::NodeExecutionRequestAdmissionRefusal,
        payload: super::process_control::rejected_ingress::RejectedIngressPayload,
        ingress: super::node_api::WorkerIngressResponsibility,
    ) -> NodeRequestRefusal {
        let Some(work) = admission.partial else {
            return NodeHostRefusal::new(
                "Rejected admission has no original partial",
                (admission, payload, ingress),
            )
            .into();
        };
        match host.capture_failed_admission_partial(work, payload, ingress) {
            Ok(()) => NodeRequestRefusal::OwnerFailed,
            Err(original) => NodeHostRefusal::new(
                "Rejected admission original partial capture",
                (admission, original),
            )
            .into(),
        }
    }
    #[cfg(test)]
    pub(crate) fn task_update_retirement_for_test(
        &self,
        node_execution: NodeExecutionRef,
        task: novarocks_execution_types::TaskIdentity,
    ) -> Option<(bool, bool)> {
        task.verify_node_execution(node_execution).ok()?;
        let address = self.directory.node_execution(node_execution)?;
        let mut host = address.lock()?;
        Some((host.task(task).is_some(), host.has_retired_task_read(task)))
    }
    pub(crate) fn submit_task_domain(
        &self,
        node_execution: NodeExecutionRef,
        original: novarocks_execution_types::UpdateTask,
        deadline: MonotonicInstant,
        ingress: super::node_api::WorkerIngressResponsibility,
    ) -> Result<super::node_execution_host::TaskRequestHandle, NodeRequestRefusal> {
        use super::node_execution_host::requests::NodeExecutionRequestError;
        use super::process_control::rejected_ingress::RejectedIngressPayload;
        if self.serving.is_draining() || !self.tasks.intake_open() {
            return Err(
                NodeHostRefusal::new("Task domain intake is closed", (original, ingress)).into(),
            );
        }
        if original
            .identity()
            .verify_node_execution(node_execution)
            .is_err()
        {
            return Err(NodeHostRefusal::new(
                "Task domain NodeExecution identity",
                (original, ingress),
            )
            .into());
        }
        let Some(address) = self.directory.node_execution(node_execution) else {
            return Err(NodeHostRefusal::new(
                "Task domain NodeExecution address",
                (original, ingress),
            )
            .into());
        };
        let Some(mut host) = address.lock() else {
            return Err(NodeHostRefusal::new(
                "Task domain NodeExecution owner",
                (original, ingress),
            )
            .into());
        };
        let snapshot = match self.runtime.snapshot(host.actor()) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                return Err(NodeHostRefusal::new(
                    "Task domain original owner gate",
                    (error, original, ingress),
                )
                .into());
            }
        };
        if snapshot.failed {
            drop(host);
            return Err(self.reject_failed_ingress(
                node_execution,
                RejectedIngressPayload::TaskDomain(original),
                ingress,
            ));
        }
        let live = match host.task_domain_uses_live_route(original.identity()) {
            Ok(live) => live,
            Err(NodeExecutionRequestError::OwnerFailed) => {
                drop(host);
                return Err(self.reject_failed_ingress(
                    node_execution,
                    RejectedIngressPayload::TaskDomain(original),
                    ingress,
                ));
            }
            Err(error) => {
                return Err(NodeHostRefusal::new(
                    "Task domain original route",
                    (error, original, ingress),
                )
                .into());
            }
        };
        if !live {
            let task = original.identity();
            let (work, handle) = match host.admit_task_update_inspection(
                &self.requests,
                self.next_source(),
                &original,
                deadline,
            ) {
                Ok(admitted) => admitted,
                Err(error)
                    if error.partial.is_none()
                        && matches!(error.error, NodeExecutionRequestError::OwnerFailed) =>
                {
                    drop(host);
                    return Err(self.reject_failed_ingress(
                        node_execution,
                        RejectedIngressPayload::TaskDomain(original),
                        ingress,
                    ));
                }
                Err(error) if error.partial.is_some() => {
                    return Err(Self::reject_failed_admission_partial(
                        &mut host,
                        error,
                        RejectedIngressPayload::TaskDomain(original),
                        ingress,
                    ));
                }
                Err(error)
                    if error.partial.is_none()
                        && matches!(error.error, NodeExecutionRequestError::AdmissionClosed) =>
                {
                    drop(host);
                    return Err(self.refuse_closed_ingress(
                        node_execution,
                        "Task domain original inspection R admission",
                        error,
                        RejectedIngressPayload::TaskDomain(original),
                        ingress,
                    ));
                }
                Err(error) => {
                    return Err(NodeHostRefusal::new(
                        "Task domain original inspection R admission",
                        (error, original, ingress),
                    )
                    .into());
                }
            };
            if let Err((error, original, ingress)) =
                host.capture_task_update_inspection(work, original, ingress)
            {
                return Err(NodeHostRefusal::new(
                    "Task domain original inspection capture",
                    (error, original, ingress, handle),
                )
                .into());
            }
            return match host.submit_task_update_inspection(work, task) {
                Ok(()) => Ok(handle),
                Err(original) => Err(NodeHostRefusal::new(
                    "Task domain original inspection handoff",
                    (original, handle),
                )
                .into()),
            };
        }
        let (work, handle) =
            match host.admit_task_domain_request(&self.requests, &original, deadline) {
                Ok(admitted) => admitted,
                Err(error)
                    if error.partial.is_none()
                        && matches!(error.error, NodeExecutionRequestError::OwnerFailed) =>
                {
                    drop(host);
                    return Err(self.reject_failed_ingress(
                        node_execution,
                        RejectedIngressPayload::TaskDomain(original),
                        ingress,
                    ));
                }
                Err(error) if error.partial.is_some() => {
                    return Err(Self::reject_failed_admission_partial(
                        &mut host,
                        error,
                        RejectedIngressPayload::TaskDomain(original),
                        ingress,
                    ));
                }
                Err(error)
                    if error.partial.is_none()
                        && matches!(error.error, NodeExecutionRequestError::AdmissionClosed) =>
                {
                    drop(host);
                    return Err(self.refuse_closed_ingress(
                        node_execution,
                        "Task domain original R admission",
                        error,
                        RejectedIngressPayload::TaskDomain(original),
                        ingress,
                    ));
                }
                Err(error) => {
                    return Err(NodeHostRefusal::new(
                        "Task domain original R admission",
                        (error, original, ingress),
                    )
                    .into());
                }
            };
        match host.capture_task_domain(
            work,
            original,
            self.tasks
                .execution
                .as_ref()
                .expect("open Task domain execution port")
                .clone(),
            self.next_payload(),
        ) {
            Ok(()) => Ok(handle),
            Err((error, original)) => {
                match host.capture_refused_task_domain(work, original, ingress) {
                    Ok(()) => Ok(handle),
                    Err(original) => Err(NodeHostRefusal::new(
                        "Task domain original source capture",
                        (error, original, handle),
                    )
                    .into()),
                }
            }
        }
    }
    pub(crate) fn submit_node_execution_domain(
        &self,
        original: novarocks_execution_types::AdvanceNodeExecutionDomain,
        deadline: MonotonicInstant,
        ingress: super::node_api::WorkerIngressResponsibility,
        #[cfg(novarocks_dev_controls)] panic_on_advance: bool,
    ) -> Result<super::node_execution_host::NodeExecutionRequestHandle, NodeRequestRefusal> {
        use super::node_execution_host::requests::NodeExecutionRequestError;
        use super::process_control::rejected_ingress::RejectedIngressPayload;
        if self.serving.is_draining() || !self.tasks.intake_open() {
            return Err(NodeHostRefusal::new(
                "NodeExecution domain intake is closed",
                (original, ingress),
            )
            .into());
        }
        let node_execution = original.node_execution();
        let Some(address) = self.directory.node_execution(node_execution) else {
            return Err(
                NodeHostRefusal::new("NodeExecution domain address", (original, ingress)).into(),
            );
        };
        let Some(mut host) = address.lock() else {
            return Err(
                NodeHostRefusal::new("NodeExecution domain owner", (original, ingress)).into(),
            );
        };
        let snapshot = match self.runtime.snapshot(host.actor()) {
            Ok(snapshot) => snapshot,
            Err(error) => {
                return Err(NodeHostRefusal::new(
                    "NodeExecution domain original owner gate",
                    (error, original, ingress),
                )
                .into());
            }
        };
        if snapshot.failed {
            drop(host);
            return Err(self.reject_failed_ingress(
                node_execution,
                RejectedIngressPayload::NodeExecutionDomain(original),
                ingress,
            ));
        }
        let (work, handle) = match host.admit_request(
            &self.requests,
            self.next_source(),
            novarocks_control_runtime_core::mailbox::InputClass::Ordinary,
            original.envelope().operation_id(),
            deadline,
        ) {
            Ok(admitted) => admitted,
            Err(error)
                if error.partial.is_none()
                    && matches!(error.error, NodeExecutionRequestError::OwnerFailed) =>
            {
                drop(host);
                return Err(self.reject_failed_ingress(
                    node_execution,
                    RejectedIngressPayload::NodeExecutionDomain(original),
                    ingress,
                ));
            }
            Err(error) if error.partial.is_some() => {
                return Err(Self::reject_failed_admission_partial(
                    &mut host,
                    error,
                    RejectedIngressPayload::NodeExecutionDomain(original),
                    ingress,
                ));
            }
            Err(error)
                if error.partial.is_none()
                    && matches!(error.error, NodeExecutionRequestError::AdmissionClosed) =>
            {
                drop(host);
                return Err(self.refuse_closed_ingress(
                    node_execution,
                    "NodeExecution domain original R admission",
                    error,
                    RejectedIngressPayload::NodeExecutionDomain(original),
                    ingress,
                ));
            }
            Err(error) => {
                return Err(NodeHostRefusal::new(
                    "NodeExecution domain original R admission",
                    (error, original, ingress),
                )
                .into());
            }
        };
        match host.capture_node_execution_domain(work, original, self.next_payload()) {
            Ok(()) => {
                #[cfg(novarocks_dev_controls)]
                if panic_on_advance {
                    host.mark_owner_panic_on_advance(work);
                }
                Ok(handle)
            }
            Err((error, original)) => {
                match host.capture_refused_node_execution_domain(work, original, ingress) {
                    Ok(()) => Ok(handle),
                    Err(original) => Err(NodeHostRefusal::new(
                        "NodeExecution domain original source capture",
                        (error, original, handle),
                    )
                    .into()),
                }
            }
        }
    }
    /// Task-identity cancellation is routed by the actual Worker directory.
    /// Missing ownership is a protocol refusal before R/Work admission, never
    /// a Cancel tombstone or a fabricated successful Task delivery.
    pub(crate) fn submit_cancel_task(
        &self,
        request: novarocks_execution_types::CancelTask,
        deadline: MonotonicInstant,
    ) -> Result<NodeCancelHandle, NodeRequestRefusal> {
        use super::node_execution_host::requests::NodeExecutionRequestError;
        use novarocks_worker_decisions::node_execution::{
            NodeExecutionCommand, TaskControlRefusal,
        };
        let task = request.identity();
        let Some(node_execution) = self.directory.task_node_execution(task) else {
            return Ok(NodeCancelHandle::Refused(TaskControlRefusal::NotOwned));
        };
        let Some(address) = self.directory.node_execution(node_execution) else {
            return Ok(NodeCancelHandle::Refused(TaskControlRefusal::NotOwned));
        };
        let Some(mut host) = address.lock() else {
            // This exact cell has already moved to its actual removed owner.
            return Ok(NodeCancelHandle::Refused(TaskControlRefusal::NotOwned));
        };
        let operation = request.envelope().operation_id();
        let command = NodeExecutionCommand::Cancel {
            task,
            reason: request.reason(),
        };
        let awaiting_seal = host.task_read_awaits_seal(task);
        if host.has_retired_task_read(task) || awaiting_seal {
            // The original physical retirement proof replaces the departed
            // producer. Until that actual transfer, the same paid R waits
            // without borrowing the Task's closing causal sources.
            let (work, handle) = match host.admit_request(
                &self.requests,
                self.next_source(),
                novarocks_control_runtime_core::mailbox::InputClass::Control,
                operation,
                deadline,
            ) {
                Ok(original) => original,
                Err(original)
                    if original.partial.is_none()
                        && matches!(original.error, NodeExecutionRequestError::OwnerFailed) =>
                {
                    return Err(NodeRequestRefusal::OwnerFailed);
                }
                Err(original) => {
                    return Err(NodeHostRefusal::new(
                        "Cancel retained Task R admission",
                        (original, command),
                    )
                    .into());
                }
            };
            let submission = if awaiting_seal {
                host.submit_deferred_task_read(work, command)
            } else {
                host.submit_retired_task_command(work, command)
            };
            return match submission {
                Ok(()) => Ok(NodeCancelHandle::NodeExecution(handle)),
                Err(original) => Err(NodeHostRefusal::new(
                    "Cancel retained Task original handoff",
                    (original, handle),
                )
                .into()),
            };
        }
        let (work, handle) = match host.admit_task_request(
            &self.requests,
            task,
            novarocks_control_runtime_core::mailbox::InputClass::Control,
            operation,
            deadline,
        ) {
            Ok(original) => original,
            Err(original)
                if original.partial.is_none()
                    && matches!(original.error, NodeExecutionRequestError::UnknownTask) =>
            {
                return Ok(NodeCancelHandle::Refused(TaskControlRefusal::NotOwned));
            }
            Err(original)
                if original.partial.is_none()
                    && matches!(original.error, NodeExecutionRequestError::OwnerFailed) =>
            {
                return Err(NodeRequestRefusal::OwnerFailed);
            }
            Err(original) => {
                return Err(NodeHostRefusal::new(
                    "Cancel Task original R admission",
                    (original, command),
                )
                .into());
            }
        };
        match host.submit_request(work, command) {
            Ok(()) => Ok(NodeCancelHandle::Task(handle)),
            Err(original) => Err(NodeHostRefusal::new(
                "Cancel Task original causal handoff",
                (original, handle),
            )
            .into()),
        }
    }

    #[cfg(test)]
    pub(crate) fn submit_task_command(
        &self,
        node_execution: NodeExecutionRef,
        operation: TaskOperationId,
        deadline: MonotonicInstant,
        command: novarocks_worker_decisions::node_execution::NodeExecutionCommand,
    ) -> Result<super::node_execution_host::TaskRequestHandle, NodeHostRefusal> {
        use novarocks_worker_decisions::node_execution::NodeExecutionCommand;
        if !matches!(
            &command,
            NodeExecutionCommand::Cancel { .. }
                | NodeExecutionCommand::GetFinalInfo { .. }
                | NodeExecutionCommand::GetDynamicFilters { .. }
        ) {
            return Err(NodeHostRefusal::new(
                "Task command requires its original source",
                command,
            ));
        }
        let task = command.task().expect("qualified Task command");
        if task.verify_node_execution(node_execution).is_err() {
            return Err(NodeHostRefusal::new(
                "Task command node execution identity",
                command,
            ));
        }
        let Some(address) = self.directory.node_execution(node_execution) else {
            return Err(NodeHostRefusal::new(
                "Task command NodeExecution address",
                command,
            ));
        };
        let Some(mut host) = address.lock() else {
            return Err(NodeHostRefusal::new(
                "Task command NodeExecution owner",
                command,
            ));
        };
        let (work, handle) = match host.admit_task_request(
            &self.requests,
            task,
            novarocks_control_runtime_core::mailbox::InputClass::Control,
            operation,
            deadline,
        ) {
            Ok(original) => original,
            Err(original) => {
                return Err(NodeHostRefusal::new(
                    "Task command R admission",
                    (original, command),
                ));
            }
        };
        match host.submit_request(work, command) {
            Ok(()) => Ok(handle),
            Err(original) => Err(NodeHostRefusal::new(
                "Task command original causal handoff",
                (original, handle),
            )),
        }
    }

    #[cfg(test)]
    pub(crate) fn print_neutral_task_inventory(
        &self,
        node_execution: NodeExecutionRef,
        task: novarocks_execution_types::TaskIdentity,
    ) {
        if let Some(address) = self.directory.node_execution(node_execution)
            && let Some(mut host) = address.lock()
        {
            host.print_original_execution_inventory();
            host.print_neutral_task_io_inventory(task);
            if let Some(owner) = host.task(task) {
                owner.print_neutral_production_inventory();
            }
        }
    }
    /// Physical pool owners stay with process composition until all these
    /// original producers drain. Handles alone confer no new admission.
    pub(crate) fn from_started(
        mut root: ProcessControlOwner,
        node_executions: NodeExecutionExecutorHandles,
        mut tasks: TaskIoPorts,
        mut establish: EstablishExecutorHandles,
        factory: Arc<dyn NodeExecutionHostFactory>,
        config: NodeExecutionHostConfig,
        actor_ids: NodeActorIds,
        clock: Arc<dyn Clock>,
        initial_serving: WorkerServingState,
    ) -> Result<Self, NodeHostRefusal> {
        if tasks.lifecycle.is_none()
            || tasks.capacity.is_none()
            || tasks.observation.is_none()
            || tasks.protocol_events.is_none()
        {
            return Err(NodeHostRefusal::new(
                "node geometry",
                (
                    root,
                    node_executions,
                    tasks,
                    establish,
                    factory,
                    config,
                    actor_ids,
                    clock,
                ),
            ));
        }
        if let Some(signal) = &tasks.capacity {
            let original = match root.task_capacity_signal() {
                Ok(original) => original,
                Err(error) => {
                    return Err(NodeHostRefusal::new(
                        "Task capacity source",
                        (
                            error,
                            root,
                            node_executions,
                            tasks,
                            establish,
                            factory,
                            config,
                            actor_ids,
                            clock,
                        ),
                    ));
                }
            };
            if !original.same_signal(signal)
                || !original.same_signal(node_executions.capacity_signal())
            {
                return Err(NodeHostRefusal::new(
                    "Task capacity source origin",
                    (
                        root,
                        node_executions,
                        tasks,
                        establish,
                        factory,
                        config,
                        actor_ids,
                        clock,
                    ),
                ));
            }
        }
        if let Err(error) = root.enable_internal_source() {
            return Err(NodeHostRefusal::new(
                "Root internal source",
                (
                    error,
                    root,
                    node_executions,
                    tasks,
                    establish,
                    factory,
                    config,
                    actor_ids,
                    clock,
                ),
            ));
        }
        // The original NodeExecution cleanup workers share the validated
        // capacity signal, independently of the Task disposal pool.
        establish.bind_control(node_executions.clone());
        tasks.control = Some(node_executions.clone());
        let runtime = root.runtime().clone();
        tasks
            .protocol_events
            .as_ref()
            .expect("validated Task ports")
            .local_activity()
            .bind_node(clock.clone(), move || runtime.notify_pollers());
        Ok(Self {
            clock,
            runtime: root.runtime().clone(),
            root_registration: root.registration().clone(),
            directory: root.service().directory(),
            requests: root.request_ready().clone(),
            metrics_ledger: root.ledger().clone(),
            preparation_usage: tasks
                .preparation
                .as_ref()
                .map(|pool| pool.usage().clone())
                .unwrap_or_default(),
            poller_observation: OnceLock::new(),
            control: ControlHostCell::new(root),
            #[cfg(novarocks_dev_controls)]
            panic_requested: std::sync::atomic::AtomicBool::new(false),
            root_ready_scan: AtomicUsize::new(0),
            serving: Arc::new(WorkerDrainState::with_state(initial_serving)),
            node_executions,
            tasks,
            establish,
            factory,
            config,
            actor_ids,
            rows: Mutex::new(NodeExecutionRows::default()),
        })
    }
    pub(crate) fn route(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Option<PublishedSnapshot<NodeExecutionRoute>> {
        self.rows
            .lock()
            .expect("original NodeExecution route rows")
            .node_executions
            .get(&node_execution)
            .map(|row| row.route.clone())
    }
    pub(crate) fn serving(&self) -> &Arc<WorkerDrainState> {
        &self.serving
    }
    pub(crate) fn publish_ready(&self) -> bool {
        let _root = self.control.lock();
        self.serving.publish_ready()
    }
    pub(crate) fn begin_drain(&self) -> Result<(), NodeHostRefusal> {
        let mut root = self.control.lock();
        root.begin_drain()
            .map_err(|original| NodeHostRefusal::new("Root admission drain", original))?;
        self.serving.publish_drain();
        Ok(())
    }
    pub(crate) fn confirm_ingress_closed(&self) -> Result<(), NodeHostRefusal> {
        // The original owner publishes and wakes under this same lock. A
        // poller can retire Root after unlock, so a second wake is not valid.
        self.control
            .lock()
            .confirm_ingress_closed()
            .map_err(|original| NodeHostRefusal::new("Root physical ingress closure", original))
    }
    /// Arm the real observer before the Core can publish, without a scheduler race.
    #[cfg(test)]
    pub(crate) fn pending_abort_for_test(
        &self,
        node_execution: NodeExecutionRef,
        operation: TaskOperationId,
        deadline: MonotonicInstant,
        context: &mut std::task::Context<'_>,
    ) -> ControlRequestHandle {
        use std::future::Future;
        let (input, mut handle) = self
            .control
            .lock()
            .admit_request(self.next_source(), operation, deadline)
            .unwrap_or_else(|_| panic!("failed to admit Abort"));
        assert!(std::pin::Pin::new(&mut handle).poll(context).is_pending());
        self.control
            .lock()
            .submit_request(
                input,
                ControlInput::Abort {
                    node_execution,
                    cause: novarocks_execution_types::AbortCause::QueryFailed,
                },
            )
            .unwrap_or_else(|_| panic!("failed to submit Abort"));
        handle
    }
    /// An already admitted neutral request moves directly to the same Root.
    pub(crate) fn submit_control(
        &self,
        source: ActorId,
        operation: TaskOperationId,
        deadline: MonotonicInstant,
        command: ControlInput,
    ) -> Result<ControlRequestHandle, NodeHostRefusal> {
        let mut root = self.control.lock();
        let (input, handle) = match root.admit_request(source, operation, deadline) {
            Ok(admitted) => admitted,
            Err(error) => {
                return Err(NodeHostRefusal::new(
                    "Root request admission",
                    (error, command),
                ));
            }
        };
        match root.submit_request(input, command) {
            Ok(()) => Ok(handle),
            Err(error) => Err(NodeHostRefusal::new(
                "Root request submission",
                (error, handle),
            )),
        }
    }
    pub(crate) fn begin_status_subscription(
        &self,
        node_execution: NodeExecutionRef,
        source: ActorId,
        operation: TaskOperationId,
        deadline: MonotonicInstant,
        generation: u64,
        resume_revision: u64,
    ) -> Result<
        super::node_execution_host::requests::observation::NodeExecutionObservationStream,
        NodeHostRefusal,
    > {
        let Some(address) = self.directory.node_execution(node_execution) else {
            return Err(NodeHostRefusal::new(
                "status subscription NodeExecution address",
                resume_revision,
            ));
        };
        let Some(mut host) = address.lock() else {
            return Err(NodeHostRefusal::new(
                "status subscription NodeExecution owner",
                resume_revision,
            ));
        };
        let (work, handle) = host
            .begin_status_subscription(
                &self.requests,
                source,
                operation,
                deadline,
                generation,
                resume_revision,
            )
            .map_err(|original| {
                NodeHostRefusal::new("status subscription original R handoff", original)
            })?;
        drop(host);
        Ok(
            super::node_execution_host::requests::observation::NodeExecutionObservationStream::from_request(
                address, work, handle,
            ),
        )
    }

    #[cfg(novarocks_dev_controls)]
    pub(super) fn report_selected_work_failure(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Result<(), &'static str> {
        let address = self
            .directory
            .node_execution(node_execution)
            .ok_or("selected NodeExecution missing")?;
        let host = address.lock().ok_or("selected NodeExecution retired")?;
        let notice = host.ready_notice().clone();
        drop(host);
        notice.work_failed();
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn submit_node_execution(
        &self,
        node_execution: NodeExecutionRef,
        source: ActorId,
        operation: TaskOperationId,
        deadline: MonotonicInstant,
        command: novarocks_worker_decisions::node_execution::NodeExecutionCommand,
    ) -> Result<super::node_execution_host::NodeExecutionRequestHandle, NodeRequestRefusal> {
        self.submit_node_execution_control(
            node_execution,
            source,
            operation,
            deadline,
            command,
            #[cfg(novarocks_dev_controls)]
            false,
        )
    }
    pub(crate) fn submit_node_execution_control(
        &self,
        node_execution: NodeExecutionRef,
        source: ActorId,
        operation: TaskOperationId,
        deadline: MonotonicInstant,
        command: novarocks_worker_decisions::node_execution::NodeExecutionCommand,
        #[cfg(novarocks_dev_controls)] panic_on_release: bool,
    ) -> Result<super::node_execution_host::NodeExecutionRequestHandle, NodeRequestRefusal> {
        use novarocks_worker_decisions::node_execution::NodeExecutionCommand;
        if !matches!(
            &command,
            NodeExecutionCommand::Abort { .. } | NodeExecutionCommand::Release
        ) {
            // Task-causal commands and rich updates enter through their
            // original paid source/cut owners, not this neutral control port.
            return Err(NodeHostRefusal::new(
                "NodeExecution control command requires its original source",
                command,
            )
            .into());
        }
        let Some(address) = self.directory.node_execution(node_execution) else {
            return Err(NodeHostRefusal::new("NodeExecution request address", command).into());
        };
        let Some(mut host) = address.lock() else {
            return Err(NodeHostRefusal::new("NodeExecution request owner", command).into());
        };
        let (work, handle) = match host.admit_request(
            &self.requests,
            source,
            novarocks_control_runtime_core::mailbox::InputClass::Control,
            operation,
            deadline,
        ) {
            Ok(original) => original,
            Err(error) => {
                if matches!(
                    error.error,
                    super::node_execution_host::NodeExecutionRequestError::OwnerFailed
                ) && error.partial.is_none()
                {
                    // Only these plain control commands enter this port.
                    // No R, rich input or partial was admitted on this branch.
                    drop(host);
                    drop(command);
                    return Err(NodeRequestRefusal::OwnerFailed);
                }
                return Err(NodeHostRefusal::new(
                    "NodeExecution request admission",
                    (error, command),
                )
                .into());
            }
        };
        #[cfg(novarocks_dev_controls)]
        let submitted = if panic_on_release {
            host.submit_request_owner_panic(work, command)
        } else {
            host.submit_request(work, command)
        };
        #[cfg(not(novarocks_dev_controls))]
        let submitted = host.submit_request(work, command);
        match submitted {
            Ok(()) => Ok(handle),
            Err(error) => {
                // A real Core failure can race the original admitted fill.
                // The same R already retains that refused neutral message;
                // its failure supervisor publishes and drains the same cell.
                if error.command.is_none()
                    && host
                        .retains_refused_node_execution_control(work)
                        .map_err(|error| {
                            NodeHostRefusal::new(
                                "NodeExecution original refused control input",
                                error,
                            )
                        })?
                {
                    return Ok(handle);
                }
                Err(
                    NodeHostRefusal::new("NodeExecution request submission", (error, handle))
                        .into(),
                )
            }
        }
    }
    /// The original Create payload is captured by its admitted R before the
    /// pure Core can elect a loader. No process-global payload lookup exists.
    pub(crate) fn submit_task_create(
        &self,
        source: ActorId,
        deadline: MonotonicInstant,
        payload: super::loading::TaskCreatePayload,
        ingress: super::node_api::WorkerIngressResponsibility,
    ) -> Result<NodeCreateHandle, NodeRequestRefusal> {
        use super::node_execution_host::requests::{
            NodeExecutionCreationInspectionRefusal, NodeExecutionRequestError,
        };
        use super::process_control::rejected_ingress::RejectedIngressPayload;
        if self.serving.is_draining() || !self.tasks.intake_open() {
            return Err(NodeHostRefusal::new("Task intake is not open", (payload, ingress)).into());
        }
        let node_execution = payload.request.node_execution();
        let operation = payload.request.envelope().operation_id();
        let Some(address) = self.directory.node_execution(node_execution) else {
            return self
                .create_before_node_execution(source, deadline, payload)
                .map_err(Into::into);
        };
        let Some(mut host) = address.lock() else {
            return self
                .create_before_node_execution(source, deadline, payload)
                .map_err(Into::into);
        };
        let admission = match self.runtime.snapshot(host.actor()) {
            Ok(snapshot) => snapshot,
            Err(original) => {
                return Err(NodeHostRefusal::new(
                    "Create original NodeExecution gate",
                    (original, payload, ingress),
                )
                .into());
            }
        };
        if admission.failed {
            drop(host);
            return Err(self.reject_failed_ingress(
                node_execution,
                RejectedIngressPayload::Create {
                    payload,
                    binding: None,
                },
                ingress,
            ));
        }
        if host.requires_task_catalogs() && payload.request.descriptor().catalog_handles().is_none()
        {
            // Ingress decoded this metadata before taking the Worker port.
            // A refused shape cannot read the original Task decision, and its
            // unadmitted body drops in the caller after the owner unlocks.
            drop(host);
            drop(payload);
            return Ok(NodeCreateHandle::MissingCatalogMetadata);
        }
        if !admission.external_open {
            let inspection = host.inspect_creation(
                &self.requests,
                source,
                operation,
                deadline,
                payload.request.identity(),
            );
            return match inspection {
                Ok(handle) => {
                    // The actual RPC caller still owns this unadmitted
                    // carrier. Its foreign Drop runs after the owner unlocks.
                    drop(host);
                    drop(payload);
                    Ok(NodeCreateHandle::NodeExecution(handle))
                }
                Err(NodeExecutionCreationInspectionRefusal::Admission(error))
                    if error.partial.is_none()
                        && matches!(error.error, NodeExecutionRequestError::OwnerFailed) =>
                {
                    drop(host);
                    Err(self.reject_failed_ingress(
                        node_execution,
                        RejectedIngressPayload::Create {
                            payload,
                            binding: None,
                        },
                        ingress,
                    ))
                }
                Err(NodeExecutionCreationInspectionRefusal::Admission(error))
                    if error.partial.is_some() =>
                {
                    Err(Self::reject_failed_admission_partial(
                        &mut host,
                        error,
                        RejectedIngressPayload::Create {
                            payload,
                            binding: None,
                        },
                        ingress,
                    ))
                }
                Err(original) => Err(NodeHostRefusal::new(
                    "Create closed inspection",
                    (original, payload, ingress),
                )
                .into()),
            };
        }
        let protocol_generation = match host.scope().gates() {
            Ok(gates) => gates.generation,
            Err(original) => {
                return Err(NodeHostRefusal::new(
                    "Create scope generation",
                    (original, payload, ingress),
                )
                .into());
            }
        };
        let binding = super::task::TaskHostBinding {
            node_execution,
            registration: host.registration().clone(),
            task_source: self.actor_ids.next(),
            protocol_generation,
            pending: Arc::new(NodeTaskNotice(host.ready_notice().clone())),
            health: self
                .tasks
                .protocol_events
                .as_ref()
                .expect("original role execution ports were validated at Node startup")
                .execution_health(),
        };
        let (work, handle) = match host.admit_request(
            &self.requests,
            source,
            novarocks_control_runtime_core::mailbox::InputClass::Ordinary,
            operation,
            deadline,
        ) {
            Ok(original) => original,
            Err(error)
                if error.partial.is_none()
                    && matches!(error.error, NodeExecutionRequestError::OwnerFailed) =>
            {
                drop(host);
                return Err(self.reject_failed_ingress(
                    node_execution,
                    RejectedIngressPayload::Create {
                        payload,
                        binding: Some(binding),
                    },
                    ingress,
                ));
            }
            Err(error) if error.partial.is_some() => {
                return Err(Self::reject_failed_admission_partial(
                    &mut host,
                    error,
                    RejectedIngressPayload::Create {
                        payload,
                        binding: Some(binding),
                    },
                    ingress,
                ));
            }
            Err(error) => {
                tracing::warn!(error = ?error.error, "Create original request admission refused");
                return Err(NodeHostRefusal::new(
                    "Create request admission",
                    (error, payload, binding, ingress),
                )
                .into());
            }
        };
        match host.submit_task_create(work, payload, binding) {
            Ok(()) => {
                host.retain_pending_create_ingress(work, ingress);
                Ok(NodeCreateHandle::NodeExecution(handle))
            }
            Err(original) => {
                if original.originals.is_none() {
                    match host.retains_refused_create_input(work) {
                        Ok(true) => {
                            return match host.capture_refused_create_ingress(work, ingress) {
                                Ok(()) => Ok(NodeCreateHandle::NodeExecution(handle)),
                                Err((error, ingress)) => Err(NodeHostRefusal::new(
                                    "Create original refused ingress capture",
                                    (error, original, handle, ingress),
                                )
                                .into()),
                            };
                        }
                        Ok(false) => {}
                        Err(error) => {
                            return Err(NodeHostRefusal::new(
                                "Create original refused input proof",
                                (error, original, handle, ingress),
                            )
                            .into());
                        }
                    }
                }
                tracing::warn!(error = ?original.error, "Create original source handoff refused");
                Err(NodeHostRefusal::new(
                    "Create original source handoff",
                    (original, handle, ingress),
                )
                .into())
            }
        }
    }
    fn create_before_node_execution(
        &self,
        source: ActorId,
        deadline: MonotonicInstant,
        payload: super::loading::TaskCreatePayload,
    ) -> Result<NodeCreateHandle, NodeHostRefusal> {
        let node_execution = payload.request.node_execution();
        let task = payload.request.identity();
        let operation = payload.request.envelope().operation_id();
        tracing::debug!(node_execution = ?node_execution, "Create awaits its original NodeExecution address");
        // No Task has accepted this decoded input. The original caller owns
        // its physical disposal, outside all owner locks. Only the actual
        // Root R decides whether the request can retry or the owner is closed.
        drop(payload);
        self.submit_control(
            source,
            operation,
            deadline,
            ControlInput::CreateWithoutNodeExecutionAddress {
                node_execution,
                task,
            },
        )
        .map(NodeCreateHandle::BeforeNodeExecution)
    }
    /// Resolve the exact original NodeExecution, then admit the data holder and R
    /// before lending the channel. The returned read executes outside this
    /// metadata guard; Root's channel lock orders it against real sealing.
    pub(crate) fn begin_root_read(
        &self,
        node_execution: NodeExecutionRef,
        source: ActorId,
        operation: TaskOperationId,
        deadline: MonotonicInstant,
        request: &novarocks_execution_types::root_result::RootResultRead,
    ) -> Result<super::node_execution_host::NodeRootRead, super::node_execution_host::RootReadError>
    {
        let Some(address) = self.directory.node_execution(node_execution) else {
            return Err(super::node_execution_host::RootReadError::UnknownNodeExecution);
        };
        let Some(mut host) = address.lock() else {
            return Err(super::node_execution_host::RootReadError::NodeExecutionRemoved);
        };
        host.begin_root_read(&self.requests, source, operation, deadline, request)
    }
    /// The raw source enters the same original R before any getter is called.
    /// Its physical getter return drives submission; the poller never calls it.
    pub(crate) fn submit_establish(
        &self,
        source: ActorId,
        operation: TaskOperationId,
        deadline: MonotonicInstant,
        raw: novarocks_execution_types::NodeExecutionCreationHeader,
        payload: novarocks_worker_decisions::creation::PayloadId,
    ) -> Result<ControlRequestHandle, NodeHostRefusal> {
        let mut root = self.control.lock();
        let (input, handle) = match root.admit_establish_request(source, operation, deadline) {
            Ok(admitted) => admitted,
            Err(error) => return Err(NodeHostRefusal::new("Establish admission", (error, raw))),
        };
        let job = match root.begin_establish_ingress(input, raw, payload) {
            Ok(job) => job,
            Err(error) => {
                return Err(NodeHostRefusal::new(
                    "Establish source custody",
                    (error, handle),
                ));
            }
        };
        if let Err(original) = root.stage_establish_getter(input, job) {
            return Err(NodeHostRefusal::new(
                "Establish getter staging",
                (original, handle),
            ));
        }
        Ok(handle)
    }
    pub(crate) fn start_pollers(
        self: &Arc<Self>,
        workers: usize,
    ) -> Result<PollerPool<WorkerActor>, std::io::Error> {
        let node = self.clone();
        #[cfg(novarocks_dev_controls)]
        let poller = self.clone();
        let activity = self.local_activity();
        PollerPool::start_with_host_timer(
            self.runtime.clone(),
            self.clock.clone(),
            workers,
            move |now, turn| {
                if let Err(original) = node.advance(now, turn, 8) {
                    // Keep all refused captures alive across the fatal boundary.
                    let detail = format!("Worker host driver invariant failed: {original:?}");
                    std::mem::forget(original);
                    novarocks_process_stop::stop(
                        novarocks_process_stop::Category::SharedCorruption,
                        "worker_host",
                        &detail,
                    );
                }
            },
            move |now| {
                // A timer wake does not require a runnable protocol actor.
                #[cfg(novarocks_dev_controls)]
                if poller
                    .panic_requested
                    .swap(false, std::sync::atomic::Ordering::AcqRel)
                {
                    panic!("injected shared control poller panic");
                }
                activity.advance(now)
            },
        )
    }

    pub(crate) fn local_activity(&self) -> crate::WorkerLocalActivity {
        self.tasks
            .protocol_events
            .as_ref()
            .expect("validated Task ports")
            .local_activity()
    }

    pub(crate) fn advance(
        &self,
        _now: Tick,
        turn: ActorHostTurn<WorkerActor>,
        budget: usize,
    ) -> Result<NodeHostProgress, NodeHostRefusal> {
        if turn.matches_registration(&self.root_registration) {
            for notice in turn.take_header_readiness(budget) {
                self.control
                    .lock()
                    .notify_request_header_readiness(&notice)
                    .map_err(|error| {
                        NodeHostRefusal::new("Root original header readiness", error)
                    })?;
            }
            match self.advance_root(&turn, budget) {
                Ok(mut progress) => {
                    let rows_empty = self
                        .rows
                        .lock()
                        .expect("original NodeExecution route rows")
                        .node_executions
                        .is_empty();
                    if self.serving.is_draining() && rows_empty {
                        let drain = self.control.lock().advance_drain().map_err(|original| {
                            NodeHostRefusal::new("Root metadata drain", original)
                        })?;
                        progress.runnable |= drain.runnable;
                        if drain.ready {
                            let pure =
                                self.control.lock().finish_drain(turn).map_err(|original| {
                                    NodeHostRefusal::new(
                                        "Root physical metadata teardown",
                                        original,
                                    )
                                })?;
                            drop(pure);
                            // Root removal precedes the last Scope removal.
                            // Publish a change after both actual inventories
                            // have exited so a draining join cannot miss it.
                            self.runtime.notify_pollers();
                            return Ok(progress);
                        }
                    }
                    turn.release(progress.runnable).map_err(|original| {
                        NodeHostRefusal::new("Root host turn release", original)
                    })?;
                    Ok(progress)
                }
                Err(original) => Err(NodeHostRefusal::new("Root host turn", (turn, original))),
            }
        } else {
            self.advance_node_execution(turn, budget)
        }
    }
    fn advance_root(
        &self,
        turn: &ActorHostTurn<WorkerActor>,
        budget: usize,
    ) -> Result<NodeHostProgress, NodeHostRefusal> {
        let mut progress = NodeHostProgress::default();
        if budget == 0 {
            return Ok(progress);
        }
        let partials = self
            .control
            .lock()
            .advance_request_partials(budget)
            .map_err(|original| {
                NodeHostRefusal::new("Root original request partial retirement", original)
            })?;
        progress.runnable |= partials.runnable;
        let indexed = self
            .control
            .lock()
            .index_control_effects(budget)
            .map_err(|original| NodeHostRefusal::new("Root effect index", original))?;
        // Only the original Common Root turn updates this scan. The count is
        // routing metadata, never an action/Work/exit authority. A bounded
        // NotReady prefix must neither hide its ready tail nor spin forever.
        let mut remaining = self.root_ready_scan.load(Ordering::Relaxed);
        if indexed.units > 0 || remaining == 0 {
            remaining = self.control.lock().resources().dispatch.ready_positions();
        }
        for _ in 0..budget {
            let positions = self.control.lock().resources().dispatch.ready_positions();
            let allowance = remaining.min(positions).min(budget);
            if allowance == 0 {
                remaining = 0;
                break;
            }
            let ticket = self
                .control
                .lock()
                .take_control_effect(allowance)
                .map_err(|original| NodeHostRefusal::new("Root effect dispatch", original))?;
            let Some(ticket) = ticket else {
                remaining -= allowance;
                break;
            };
            self.handoff_root_effect(ticket)?;
            progress.root_effects += 1;
            remaining = self.control.lock().resources().dispatch.ready_positions();
        }
        self.root_ready_scan.store(remaining, Ordering::Relaxed);
        let io = self
            .control
            .advance_ready(
                turn,
                &self.establish,
                self.tasks.protocol_events.as_ref(),
                budget,
            )
            .map_err(|original| NodeHostRefusal::new("Root source/route progress", original))?;
        let mut root = self.control.lock();
        root.advance_internal()
            .map_err(|original| NodeHostRefusal::new("Root internal progress", original))?;
        progress.runnable |= remaining > 0
            || progress.root_effects == budget
            || io.runnable
            || root
                .resources()
                .dispatch
                .has_unindexed(&self.runtime)
                .map_err(|original| NodeHostRefusal::new("Root committed tail", original))?;
        drop(root);
        progress.runnable |= self.advance_parent_rows(budget)?;
        if let Some(signal) = &self.tasks.capacity {
            progress.runnable |= signal.drain_pending(budget).map_err(|original| {
                NodeHostRefusal::new("Task physical capacity progress", original)
            })?;
        }
        if let Some(input) = self
            .runtime
            .pending_timer_input(self.root_registration.actor())
            .map_err(|original| NodeHostRefusal::new("Root original timer input", original))?
        {
            match self
                .runtime
                .retire_input(self.root_registration.actor(), input)
            {
                Ok(())
                | Err(
                    novarocks_control_runtime::actor_turn::ActorTurnError::InputStillQueued
                    | novarocks_control_runtime::actor_turn::ActorTurnError::EffectsRemain,
                ) => {}
                Err(original) => {
                    return Err(NodeHostRefusal::new("Root timer retirement", original));
                }
            }
        }
        Ok(progress)
    }
    fn complete_root(
        &self,
        ticket: novarocks_control_runtime::actor_turn::EffectTicket<WorkerAction>,
    ) -> Result<(), NodeHostRefusal> {
        let ordered = match self
            .control
            .lock()
            .resources()
            .dispatch
            .requires_completion(&ticket)
        {
            Ok(ordered) => ordered,
            Err(error) => {
                return Err(NodeHostRefusal::new(
                    "Root original dispatch policy",
                    (error, ticket),
                ));
            }
        };
        let completed = self
            .runtime
            .effect_completed_with_receipt(ticket)
            .map_err(|original| NodeHostRefusal::new("Root effect completion", original))?;
        let mut root = self.control.lock();
        if ordered {
            root.control_completion_observed_with_receipt(&completed)
                .map_err(|original| NodeHostRefusal::new("Root ordered completion", original))?;
        } else {
            root.note_control_input_progress(completed.input());
        }
        Ok(())
    }
    fn handoff_root_effect(
        &self,
        ticket: novarocks_control_runtime::actor_turn::EffectTicket<WorkerAction>,
    ) -> Result<(), NodeHostRefusal> {
        // Only frozen neutral facts are cloned; no rich source enters this switch.
        match ticket.effect.clone() {
            WorkerAction::ControlRetention(retention) => {
                let projection = self.control.lock().resources().directory_snapshot.clone();
                if let Err((error, original)) =
                    self.runtime
                        .commit_snapshot(&ticket, &projection, Arc::new(retention))
                {
                    return Err(NodeHostRefusal::new(
                        "directory retention publication",
                        (error, original, ticket),
                    ));
                }
                self.complete_root(ticket)
            }
            WorkerAction::ControlReply(_) | WorkerAction::ForwardAbort(_) => self
                .control
                .lock()
                .publish_request_reply(ticket)
                .map_err(|original| NodeHostRefusal::new("Root reply publication", original)),
            WorkerAction::Control {
                effect:
                    ControlEffect::Materialize {
                        node_execution,
                        header: establishment,
                        generation,
                        reservation,
                    },
                ..
            } => {
                let core = match NodeExecutionCore::new(
                    node_execution,
                    generation,
                    establishment,
                    self.config.core,
                ) {
                    Ok(core) => core,
                    Err(error) => {
                        return Err(NodeHostRefusal::new(
                            "NodeExecution configuration",
                            (error, ticket),
                        ));
                    }
                };
                let initial_route = PublishedSnapshot::new(
                    &self.control.lock().resources().scope,
                    Arc::new(NodeExecutionRoute {
                        state: NodeExecutionState::Establishing,
                        generation: runtime_generation(generation),
                    }),
                );
                {
                    let mut rows = self.rows.lock().expect("original NodeExecution route rows");
                    if rows.node_executions.contains_key(&node_execution)
                        || rows
                            .reservations
                            .contains_key(&runtime_reservation(reservation))
                    {
                        return Err(NodeHostRefusal::new("NodeExecution row geometry", ticket));
                    }
                    // Materialize is the core's original Establishing election.
                    // Subsequent state changes require actual Route publication.
                    rows.node_executions.insert(
                        node_execution,
                        NodeExecutionRow {
                            reservation: runtime_reservation(reservation),
                            removed: None,
                            retire_requested: false,
                            route: initial_route,
                        },
                    );
                    rows.reservations
                        .insert(runtime_reservation(reservation), node_execution);
                }
                if let Err(error) = self.control.lock().adopt_node_execution(
                    &ticket,
                    NodeExecutionHostBinding {
                        info_max_age: self.config.core.info_max_age,
                        actor: self.actor_ids.next(),
                        health: self
                            .tasks
                            .protocol_events
                            .as_ref()
                            .expect("original role execution ports validated at startup")
                            .execution_health(),
                        core,
                        policy: self.config.policy,
                        storage: self.config.storage.clone(),
                    },
                ) {
                    return Err(NodeHostRefusal::new(
                        "NodeExecution bootstrap",
                        (error, ticket),
                    ));
                }
                let target = self
                    .directory
                    .node_execution(node_execution)
                    .expect("same adopted NodeExecution address");
                target
                    .lock()
                    .expect("original NodeExecution host")
                    .bind_local_activity(self.local_activity());
                tracing::debug!(node_execution = ?node_execution, "Worker Node adopted original NodeExecution address");
                self.control
                    .handoff_materialization(ticket, target, self.factory.clone())
                    .map_err(|original| {
                        NodeHostRefusal::new("NodeExecution materialization handoff", original)
                    })
            }
            WorkerAction::Control {
                effect:
                    ControlEffect::Route {
                        node_execution,
                        state,
                        generation,
                    },
                ..
            } => {
                let route = self
                    .route(node_execution)
                    .expect("Route retains its original paid row");
                if let Err(original) = self.runtime.commit_snapshot(
                    &ticket,
                    &route,
                    Arc::new(NodeExecutionRoute {
                        state,
                        generation: runtime_generation(generation),
                    }),
                ) {
                    return Err(NodeHostRefusal::new(
                        "NodeExecution route publication",
                        (original, ticket),
                    ));
                }
                if let Err(error) = self.control.lock().control_publication_committed(&ticket) {
                    return Err(NodeHostRefusal::new(
                        "NodeExecution route ordering",
                        (error, ticket),
                    ));
                }
                self.complete_root(ticket)
            }
            WorkerAction::Control {
                effect: ControlEffect::RouteHeader { .. },
                ..
            } => self
                .control
                .lock()
                .handoff_establish_route(ticket)
                .map_err(|original| NodeHostRefusal::new("Establish route handoff", original)),
            WorkerAction::Control {
                effect: ControlEffect::CancelHeaderRoute { .. },
                ..
            } => self
                .control
                .lock()
                .handoff_establish_route_cancel(ticket)
                .map_err(|original| NodeHostRefusal::new("Establish route cancellation", original)),
            WorkerAction::Control {
                effect: ControlEffect::AbortNodeExecution { .. },
                ..
            } => {
                if let Err(error) = self.directory.handoff_owner_fence(&ticket) {
                    return Err(NodeHostRefusal::new(
                        "NodeExecution owner fence",
                        (error, ticket),
                    ));
                }
                self.complete_root(ticket)
            }
            WorkerAction::Control {
                effect: ControlEffect::RemoveHost { node_execution },
                ..
            } => {
                let Some(target) = self.directory.node_execution(node_execution) else {
                    return Err(NodeHostRefusal::new(
                        "NodeExecution removal address",
                        ticket,
                    ));
                };
                let notice = {
                    let host = target.lock().ok_or_else(|| {
                        NodeHostRefusal::new("NodeExecution removal original owner", node_execution)
                    })?;
                    host.ready_notice().clone()
                };
                let Some(execution) = self.tasks.execution.as_ref().cloned() else {
                    return Err(NodeHostRefusal::new(
                        "NodeExecution removal execution host",
                        ticket,
                    ));
                };
                let original = {
                    let root = self.control.lock();
                    super::node_execution_removal::NodeExecutionRemovalOwner::from_actual_effect(
                        self.runtime.clone(),
                        self.root_registration.clone(),
                        &root.resources().metadata_resources[0].work,
                        &ticket,
                        node_execution,
                        notice,
                        execution,
                    )
                };
                let (owner, job) = match original {
                    Ok(original) => original,
                    Err(refusal) => {
                        return Err(NodeHostRefusal::new(
                            "NodeExecution removal original admission",
                            (refusal, ticket),
                        ));
                    }
                };
                let mut host = target.lock().ok_or_else(|| {
                    NodeHostRefusal::new("NodeExecution removal owner disappeared", node_execution)
                })?;
                if let Err(error) = host.authorize_owner_control_removal(&ticket) {
                    return Err(NodeHostRefusal::new(
                        "NodeExecution removal intake fence",
                        (error, owner, job, ticket),
                    ));
                }
                if let Err(original) = host.stage_removal(owner, job) {
                    return Err(NodeHostRefusal::new(
                        "NodeExecution removal custody handoff",
                        (original, ticket),
                    ));
                }
                self.runtime
                    .close_actor_admission(target.registration().actor())
                    .map_err(|e| NodeHostRefusal::new("NodeExecution removal mailbox fence", e))?;
                self.runtime
                    .close_timer_source(target.registration().actor())
                    .map_err(|e| NodeHostRefusal::new("NodeExecution removal timer closure", e))?;
                drop(host);
                self.complete_root(ticket)
            }
            WorkerAction::Control {
                effect: ControlEffect::RetireReservation(reservation),
                ..
            } => {
                let node_execution = self
                    .rows
                    .lock()
                    .expect("original NodeExecution route rows")
                    .reservations
                    .get(&runtime_reservation(reservation))
                    .copied();
                if let Some(node_execution) = node_execution {
                    // Never wait for a NodeExecution while holding the route rows.
                    // The actual child-to-parent transfer holds its cell
                    // through insertion, so None here implies the original
                    // has already reached that row rather than vanished.
                    let live = self
                        .directory
                        .node_execution(node_execution)
                        .and_then(|target| {
                            target
                                .lock()
                                .map(|mut host| host.authorize_parent_retirement(&ticket))
                        });
                    let mut rows = self.rows.lock().expect("original NodeExecution route rows");
                    let row = rows
                        .node_executions
                        .get_mut(&node_execution)
                        .expect("original reservation row");
                    let result = match live {
                        Some(result) => result,
                        None => {
                            let Some(host) = row.removed.as_mut() else {
                                return Err(NodeHostRefusal::new(
                                    "NodeExecution parent retirement owner",
                                    ticket,
                                ));
                            };
                            host.authorize_parent_retirement(&ticket)
                        }
                    };
                    if let Err(error) = result {
                        return Err(NodeHostRefusal::new(
                            "NodeExecution active charge retirement",
                            (error, ticket),
                        ));
                    }
                    row.retire_requested = true;
                } else {
                    return Err(NodeHostRefusal::new(
                        "NodeExecution reservation retirement owner missing",
                        ticket,
                    ));
                }
                self.complete_root(ticket)
            }
            // Continuation hints are consumed by the pure actor projection.
            // A NodeExecution action or Root failure is never a default host ACK.
            _ => Err(NodeHostRefusal::new("unexpected Root action", ticket)),
        }
    }
    fn advance_parent_rows(&self, budget: usize) -> Result<bool, NodeHostRefusal> {
        // This finite Root turn acquires its owner before the routing rows.
        // Removed NodeExecution tails contain no live NodeExecution lock or foreign call.
        let mut root = self.control.lock();
        let mut rows = self.rows.lock().expect("original NodeExecution route rows");
        let mut runnable = false;
        // Freeze this pass's actual length; a not-yet-decided Root input
        // cannot keep a poller spinning around the same metadata address.
        let visits = rows.removed_ready.len().min(budget);
        for _ in 0..visits {
            let node_execution = rows
                .removed_ready
                .pop_front()
                .expect("actual removed owner");
            let row = rows
                .node_executions
                .get_mut(&node_execution)
                .expect("same removed NodeExecution row");
            if !row.retire_requested {
                rows.removed_ready.push_back(node_execution);
                continue;
            }
            let retired = row
                .removed
                .as_mut()
                .expect("original parent owner")
                .advance_removed_root_tail(&mut root)
                .map_err(|original| {
                    NodeHostRefusal::new("NodeExecution original removal tail", original)
                })?;
            if retired {
                let row = rows
                    .node_executions
                    .remove(&node_execution)
                    .expect("same completed parent");
                assert_eq!(
                    rows.reservations.remove(&row.reservation),
                    Some(node_execution)
                );
                // Its rich holder and original children have already exited.
                drop(row);
            } else {
                rows.removed_ready.push_back(node_execution);
                runnable = true;
            }
        }
        Ok(runnable || rows.removed_ready.len() > visits)
    }
    fn advance_node_execution(
        &self,
        mut turn: ActorHostTurn<WorkerActor>,
        budget: usize,
    ) -> Result<NodeHostProgress, NodeHostRefusal> {
        let Some(address) = self.directory.host_turn(&turn) else {
            return Err(NodeHostRefusal::new(
                "original NodeExecution host turn",
                turn,
            ));
        };
        let Some(mut host) = address.lock() else {
            return Err(NodeHostRefusal::new(
                "removed NodeExecution host turn",
                turn,
            ));
        };
        for notice in turn.take_header_readiness(budget) {
            host.notify_header_readiness(&notice);
        }
        let cold_proof = host.cold_failure_admission_needed().map_err(|original| {
            NodeHostRefusal::new("NodeExecution actual cold failure proof", original)
        })?;
        if let Some(proof) = cold_proof {
            drop(host);
            let admission = {
                let root = self.control.lock();
                super::node_execution_host::failure::cold::ColdFailureAdmission::admit(
                    &self.runtime,
                    &self.root_registration,
                    root.lifetime_author(),
                    &proof,
                )
            }
            .map_err(|original| {
                NodeHostRefusal::new("NodeExecution original cold failure Cleanup", original)
            })?;
            host = match address.lock() {
                Some(host) => host,
                None => {
                    return Err(NodeHostRefusal::new(
                        "NodeExecution cold failure install disappeared",
                        admission,
                    ));
                }
            };
            host.bind_local_activity(self.local_activity());
            if let Err(original) = host.install_cold_failure(admission) {
                return Err(NodeHostRefusal::new(
                    "NodeExecution original cold failure install",
                    original,
                ));
            }
        }
        let metadata_runnable =
            host.advance_lifecycle_metadata(&mut turn, budget)
                .map_err(|original| {
                    NodeHostRefusal::new("NodeExecution original lifecycle metadata", original)
                })?;
        let removal_runnable = host.advance_removal(&self.tasks).map_err(|original| {
            NodeHostRefusal::new("NodeExecution actual forget progress", original)
        })?;
        let advanced = match host.advance_io_handoff(
            &self.node_executions,
            &self.requests,
            &self.tasks,
            budget,
        ) {
            Ok(advanced) => advanced,
            Err(original) => {
                return Err(NodeHostRefusal::new(
                    "NodeExecution production turn",
                    (original, turn),
                ));
            }
        };
        host.observe_local_activity();
        let detached = host
            .try_detach_execution(&mut turn, self.clock.as_ref())
            .map_err(|original| {
                NodeHostRefusal::new("NodeExecution actual execution detachment", original)
            })?;
        // Only neutral proof/fact/notice leave this NodeExecution borrow. Root's
        // original internal Source serializes delivery without a second R.
        let intent = if self
            .runtime
            .snapshot(address.registration().actor())
            .map_err(|original| {
                NodeHostRefusal::new("NodeExecution custodian failure state", original)
            })?
            .failed
        {
            let proof = self
                .runtime
                .failure_proof_for(address.registration())
                .map_err(|original| {
                    NodeHostRefusal::new("NodeExecution custodian original proof", original)
                })?;
            let notice = host.ready_notice().clone();
            let now =
                MonotonicInstant::from_origin(std::time::Duration::from_nanos(self.clock.now().0));
            let fact = host
                .failed_lifecycle_intent(&proof, now)
                .map_err(|original| {
                    NodeHostRefusal::new("NodeExecution custodian lifecycle intent", original)
                })?;
            fact.map(|fact| (proof, fact, notice))
        } else {
            None
        };
        if let Some((proof, fact, notice)) = intent {
            drop(host);
            let receipt = self
                .control
                .lock()
                .enqueue_failed_lifecycle(&proof, fact, notice)
                .map_err(|original| {
                    NodeHostRefusal::new("Root original failed lifecycle Source", original)
                })?;
            host = match address.lock() {
                Some(host) => host,
                None => {
                    return Err(NodeHostRefusal::new(
                        "NodeExecution failed lifecycle receipt disappeared",
                        receipt,
                    ));
                }
            };
            host.install_failed_lifecycle_receipt(&proof, fact, receipt)
                .map_err(|original| {
                    NodeHostRefusal::new(
                        "NodeExecution original failed lifecycle receipt",
                        original,
                    )
                })?;
        }
        let parent_runnable = if host.parent_retirement_ready() {
            !host.advance_parent_teardown().map_err(|original| {
                NodeHostRefusal::new("NodeExecution hot parent retirement", original)
            })?
        } else {
            false
        };
        let progress = NodeHostProgress {
            runnable: advanced.runnable
                || metadata_runnable
                || detached
                || parent_runnable
                || removal_runnable,
            ..Default::default()
        };
        if advanced.metadata_teardown_ready {
            let pure = host.finish_metadata_teardown(turn).map_err(|original| {
                NodeHostRefusal::new("NodeExecution physical metadata teardown", original)
            })?;
            let mut rows = self.rows.lock().expect("original NodeExecution route rows");
            let row = rows
                .node_executions
                .get_mut(&address.node_execution())
                .expect("same original NodeExecution row");
            assert!(row.removed.replace(host.take_for_parent()).is_none());
            drop(rows);
            drop(host);
            drop(pure);
            self.directory.remove_original(&address);
            self.rows
                .lock()
                .expect("original NodeExecution route rows")
                .removed_ready
                .push_back(address.node_execution());
            self.runtime
                .notify_host_actor(&self.root_registration)
                .map_err(|original| {
                    NodeHostRefusal::new("Root parent retirement wake", original)
                })?;
        } else {
            drop(host);
            turn.release(progress.runnable).map_err(|original| {
                NodeHostRefusal::new("NodeExecution host turn release", original)
            })?;
        }
        Ok(progress)
    }
}

impl WorkerNodeHost {
    #[cfg(test)]
    pub(crate) fn original_node_execution_scope_for_test(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Option<novarocks_control_runtime::transaction::ScopeHandle> {
        let address = self.directory.node_execution(node_execution)?;
        let host = address.lock()?;
        Some(host.scope().clone())
    }
    pub(crate) fn node_execution_detachment_blockers(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Result<
        Option<super::node_metrics::WorkerDetachmentBlockers>,
        novarocks_control_runtime::transaction::RuntimeError,
    > {
        let Some(address) = self.directory.node_execution(node_execution) else {
            return Ok(None);
        };
        let Some(host) = address.try_lock() else {
            return Ok(None);
        };
        host.detachment_blockers()
    }
    pub(crate) fn trace_drain_inventory(&self) {
        if !tracing::enabled!(tracing::Level::DEBUG) {
            return;
        }
        let node_execution = self
            .rows
            .lock()
            .expect("original NodeExecution route rows")
            .node_executions
            .first_key_value()
            .map(|(&node_execution, _)| node_execution);
        if let Some(address) =
            node_execution.and_then(|node_execution| self.directory.node_execution(node_execution))
            && let Some(host) = address.lock()
        {
            // A bounded diagnostic prefix, never an exit predicate or a
            // request-path global owner scan.
            host.trace_drain_inventory(8);
        }
    }
    pub(crate) fn try_preparation_snapshot(
        &self,
    ) -> Result<
        Option<super::node_metrics::WorkerPreparationSnapshot>,
        super::node_metrics::WorkerPreparationObservationError,
    > {
        let original =
            self.tasks.preparation.as_ref().ok_or(
                super::node_metrics::WorkerPreparationObservationError::MissingPhysicalOwner,
            )?;
        super::node_metrics::WorkerPreparationSnapshot::sample(original)
    }
    pub(crate) fn metrics_snapshot(&self) -> super::node_metrics::WorkerNodeMetricsSnapshot {
        // Resource units and the metadata row count come from their original
        // owners; neither observation grants capacity or proves actual exit.
        super::node_metrics::WorkerNodeMetricsSnapshot::sample(
            &self.preparation_usage,
            self.directory.len(),
            self.directory.live_tasks(),
            self.requests.registered(),
        )
    }
}

impl WorkerNodeHost {
    /// Original registered inventory over a bounded observation interval.
    /// Logical channel fields share their own lock; physical atomics and
    /// different Contexts are independent samples, never an exit receipt.
    pub(crate) fn try_root_ownership_snapshot(
        &self,
    ) -> Option<crate::root_result_channel::RootOwnershipSnapshot> {
        let addresses = self.directory.try_census_addresses()?;
        let mut total = crate::root_result_channel::RootOwnershipSnapshot::default();
        for address in &addresses {
            let host = address.try_lock()?;
            total.try_add(host.try_root_ownership_snapshot()?)?;
        }
        self.directory
            .census_addresses_unchanged(&addresses)
            .then_some(total)
    }
}

impl WorkerNodeHost {
    /// The sole bootstrap owner binds its actual pool before exposing a facade.
    /// Refusal returns only neutral metadata; the caller still owns its pool.
    pub(crate) fn bind_control_plane_observation(
        &self,
        observation: PollerObservation,
    ) -> Result<(), PollerObservation> {
        self.poller_observation.set(observation)
    }
    pub(crate) fn try_control_plane_snapshot(
        &self,
    ) -> Option<super::node_metrics::WorkerControlPlaneSnapshot> {
        self.poller_observation.get()?.snapshot()
    }
    pub(crate) fn runtime_observation_snapshot(
        &self,
    ) -> Option<super::node_metrics::WorkerRuntimeObservationSnapshot> {
        self.runtime.observation_snapshot()
    }
    pub(crate) fn try_runtime_inventory_page(
        &self,
        budget: usize,
    ) -> Result<
        Option<super::node_metrics::WorkerRuntimeInventoryPage>,
        super::node_metrics::WorkerRuntimeObservationError,
    > {
        self.metrics_ledger.try_observation_inventory(budget)
    }
}

impl WorkerNodeHost {
    /// Read only original neutral metadata. Busy, poison or missing samples
    /// are unavailable, never a default zero or evidence of retirement.
    pub(crate) fn try_execution_quiescence_snapshot(
        &self,
    ) -> Option<super::node_metrics::WorkerExecutionQuiescenceSnapshot> {
        let addresses = self.directory.try_census_addresses()?;
        let mut roots = crate::root_result_channel::RootOwnershipSnapshot::default();
        let mut active_node_executions = 0u64;
        for address in &addresses {
            let host = address.try_lock()?;
            let (idle, root) = host.try_execution_observation()?;
            active_node_executions = active_node_executions.checked_add(u64::from(!idle))?;
            roots.try_add(root)?;
        }
        let sample = super::node_metrics::WorkerExecutionQuiescenceSnapshot::sample(
            &self.preparation_usage,
            self.requests.try_registered()?,
            active_node_executions,
            addresses.len(),
            self.directory.live_tasks(),
            roots,
        )?;
        self.directory
            .census_addresses_unchanged(&addresses)
            .then_some(sample)
    }
}

// Strictly cfg(test): no role, scope, report, receipt or cleanup authority escapes.
#[cfg(test)]
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct PreparationFixtureInventory {
    pub scope: novarocks_control_runtime::transaction::ScopeSnapshot,
    pub input_custodies: Vec<novarocks_control_runtime::actor_turn::StandingInputCustody>,
    pub preparation_key: Option<(
        novarocks_control_runtime_core::identity::ScopeId,
        novarocks_control_runtime_core::identity::WorkId,
    )>,
    pub body_exited: bool,
    pub child_body_exited: bool,
    pub host_borrowers_exited: bool,
    pub body_report_retired: bool,
    pub whole_report_retired: bool,
    pub stopped: bool,
    pub stop_call_exited: bool,
    pub activation: (bool, usize, usize, usize),
    pub installed: bool,
    pub physical_pending: usize,
    pub lifecycle_ids: Vec<(
        crate::control_runtime_policy::TaskLifecycleInputKind,
        novarocks_control_runtime_core::identity::ScopedWorkRef,
        novarocks_worker_decisions::proposal_summary::CutId,
        novarocks_control_runtime::exit_custody::ExitCustodyPhase,
    )>,
    pub settlement_work: Option<novarocks_control_runtime_core::identity::ScopedWorkRef>,
}
#[cfg(test)]
impl WorkerNodeHost {
    pub(crate) fn preparation_fixture_inventory(
        &self,
        node_execution: NodeExecutionRef,
        task: novarocks_execution_types::TaskIdentity,
    ) -> Option<PreparationFixtureInventory> {
        let address = self.directory.node_execution(node_execution)?;
        let mut host = address.lock()?;
        let scope = host.scope().snapshot().ok()?;
        let budget = self.runtime.snapshot(host.actor()).ok()?.standing_inputs;
        let input_custodies = self
            .runtime
            .standing_input_inventory(host.actor(), None, budget)
            .ok()?;
        let physical_pending = host.original_physical_pending_for_test();
        let owner = host.task(task)?;
        let resources = owner.resources_for_retirement();
        let preparation = owner.preparation();
        Some(PreparationFixtureInventory {
            scope,
            input_custodies,
            preparation_key: preparation.map(|p| p.key()),
            body_exited: preparation.is_some_and(|p| p.body_and_captures_exited()),
            child_body_exited: preparation
                .and_then(|p| p.host_children())
                .is_some_and(|child| child.body_has_exited()),
            host_borrowers_exited: preparation.is_some_and(|p| p.host_borrowers_exited()),
            body_report_retired: preparation.is_some_and(|p| p.body_report_retired()),
            whole_report_retired: preparation.is_some_and(|p| p.exit_report_retired()),
            stopped: resources.port.is_stopped(),
            stop_call_exited: owner
                .host_call(crate::control_runtime::task_host_call::TaskHostCallKind::Stop)
                .actual_call_exited(),
            activation: owner.activation_fixture_state(),
            installed: resources.port.current().installed(),
            physical_pending,
            lifecycle_ids: resources
                .lifecycle_inputs
                .iter()
                .map(|(kind, input)| (*kind, input.work_id(), input.cut(), input.phase()))
                .collect(),
            settlement_work: resources
                .completion
                .as_ref()
                .map(|completion| completion.settlement_work()),
        })
    }

    /// This fixture holds the original NodeExecution projection after the actual
    /// opaque host has consumed its roles. No status/exit fact is injected.
    pub(crate) fn with_original_task_projection_locked_for_test<T>(
        &self,
        node_execution: NodeExecutionRef,
        task: novarocks_execution_types::TaskIdentity,
        observe: impl FnOnce(bool) -> T,
    ) -> T {
        let address = self.directory.node_execution(node_execution).unwrap();
        let mut host = address.lock().unwrap();
        let installed = host
            .task(task)
            .unwrap()
            .resources_for_retirement()
            .port
            .current()
            .installed();
        observe(installed)
    }

    /// Rescue only this fixture's proven uninvoked original action. No new
    /// role, identity, factory or Core fact is made; callbacks run unlocked.
    pub(crate) fn resume_original_uninvoked_activation_for_test(
        &self,
        node_execution: NodeExecutionRef,
        task: novarocks_execution_types::TaskIdentity,
    ) -> bool {
        let original = {
            let address = self.directory.node_execution(node_execution).unwrap();
            let mut host = address.lock().unwrap();
            host.task(task)
                .unwrap()
                .original_uninvoked_activation_for_rescue()
                .unwrap()
        };
        original.1.activate(&original.0)
    }
}

impl WorkerNodeHost {
    pub(crate) fn try_protocol_retention_snapshot(
        &self,
    ) -> Option<super::node_metrics::WorkerProtocolRetentionSnapshot> {
        let projection = {
            let root = self.control.try_lock()?;
            let snapshot = root.resources().directory_snapshot.try_borrow()?;
            *snapshot
        };
        let addresses = self.directory.try_census_addresses()?;
        let mut node_executions =
            super::node_metrics::WorkerNodeExecutionRetentionSnapshot::empty();
        for address in &addresses {
            node_executions.try_add(address.try_lock()?.retention_snapshot()?)?;
        }
        self.directory
            .census_addresses_unchanged(&addresses)
            .then_some(super::node_metrics::WorkerProtocolRetentionSnapshot {
                node_executions,
                control: projection.control_retention,
            })
    }
}

/// The Worker alone holds the original attempt addresses and proposal ports.
mod process_memory {
    use super::{WorkerNodeHost, WorkerServingState};
    use crate::{
        ProcessMemoryAttempt, ProcessMemoryCandidate, ProcessMemoryOutcome,
        ProcessMemoryProtection, ProcessMemoryTarget,
        control_runtime::service::NodeExecutionHostAddress, task_port::TaskRuntimePort,
    };
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_execution::runtime::task::ExecutionFailure;
    use novarocks_execution_types::QueryId;
    use novarocks_memory::{ExternalRef, LocalMemoryManager};
    use std::{cmp::Reverse, sync::Arc};

    /// The directory returns attempts in ordinal order. Keep the first
    /// eligible original address per query, even if more attempts are live.
    fn select<A>(
        process: WorkerProcessId,
        balances: Vec<(ExternalRef, i64, u64)>,
        mut visit: impl FnMut(QueryId) -> Vec<(A, ProcessMemoryAttempt)>,
    ) -> (ProcessMemoryProtection, Option<A>) {
        let mut report = ProcessMemoryProtection::skipped(ProcessMemoryOutcome::NoTarget);
        let mut winner = None;
        let mut best = None;
        for (id, accounted_bytes, outstanding_growth_bytes) in balances {
            let Some(estimated_bytes) = u64::try_from(accounted_bytes)
                .ok()
                .and_then(|q| q.checked_sub(outstanding_growth_bytes))
                .filter(|&n| n > 0)
            else {
                continue;
            };
            let query = QueryId::new(id.high() as i64, id.low() as i64);
            let rank = (estimated_bytes, Reverse(query));
            let mut attempts = Vec::new();
            for (address, mut attempt) in visit(query) {
                attempt.target = attempt.target.filter(|target| {
                    target.node_execution == attempt.node_execution
                        && target.node_execution.worker_process_id() == process
                        && target.node_execution.query_execution_id().query_id() == query
                        && target
                            .task
                            .verify_node_execution(target.node_execution)
                            .is_ok()
                });
                if let Some(target) = attempt.target
                    && best.is_none_or(|previous| rank > previous)
                {
                    best = Some(rank);
                    report.selected = Some(target);
                    winner = Some(address);
                }
                attempts.push(attempt);
            }
            report.candidates.push(ProcessMemoryCandidate {
                query,
                accounted_bytes,
                outstanding_growth_bytes,
                estimated_bytes,
                attempts,
            });
        }
        (report, winner)
    }

    fn active_port(
        process: WorkerProcessId,
        address: &NodeExecutionHostAddress,
        expected: Option<ProcessMemoryTarget>,
    ) -> Option<(ProcessMemoryTarget, Arc<TaskRuntimePort>)> {
        let node_execution = address.node_execution();
        if node_execution.worker_process_id() != process {
            return None;
        }
        let ports = address.lock()?.process_memory_ports(expected);
        // Neither a directory guard nor a NodeExecution guard reaches a
        // Task publication, the source handoff, or a possible last drop.
        ports.into_iter().find_map(|(target, weak)| {
            if target.node_execution != node_execution {
                return None;
            }
            let port = weak.upgrade()?;
            if port.identity() != target.task {
                return None;
            }
            port.process_memory_phase()?;
            Some((target, port))
        })
    }

    impl WorkerNodeHost {
        pub(in crate::control_runtime) fn protect_process_memory(
            &self,
            process: WorkerProcessId,
            memory: &LocalMemoryManager,
            limit_bytes: u64,
            resident_after_purge_bytes: u64,
            still_open: impl FnOnce() -> bool,
        ) -> ProcessMemoryProtection {
            use ProcessMemoryOutcome::*;
            if self.serving.snapshot() != WorkerServingState::Running {
                return ProcessMemoryProtection::skipped(Stopping);
            }
            let Some(cause) =
                ExecutionFailure::process_memory_limit(limit_bytes, resident_after_purge_bytes)
            else {
                return ProcessMemoryProtection::skipped(BelowLimit);
            };
            let Some(balances) = memory.query_growth_balances() else {
                return ProcessMemoryProtection::skipped(BalancesUnavailable);
            };
            let (mut report, winner) = select(process, balances, |query| {
                self.directory
                    .query_addresses(query)
                    .into_iter()
                    .map(|address| {
                        let node_execution = address.node_execution();
                        let target = active_port(process, &address, None).map(|(target, _)| target);
                        (
                            address,
                            ProcessMemoryAttempt {
                                node_execution,
                                target,
                            },
                        )
                    })
                    .collect()
            });
            let Some(address) = winner else { return report };
            // Never resolve an old numeric identity through the directory
            // again. A retired address or changed payload ends this round.
            let Some((_, port)) = active_port(process, &address, report.selected) else {
                report.outcome = Stale;
                return report;
            };
            match port.submit_process_memory(cause, || {
                still_open() && self.serving.snapshot() == WorkerServingState::Running
            }) {
                Ok(receipt) => {
                    report.outcome = Submitted;
                    report.submission = Some(receipt);
                }
                Err(outcome) => report.outcome = outcome,
            }
            report
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use novarocks_cluster_types::testkit::{coordinator_process_id, worker_process_id};
        use novarocks_execution_types::{
            AttemptId, NodeExecutionRef, QueryExecutionId, StageId, TaskId, TaskIdentity,
        };
        use novarocks_worker_decisions::creation::PayloadId;

        fn attempt(process: WorkerProcessId, query: QueryId, n: u64) -> ProcessMemoryAttempt {
            let execution = QueryExecutionId::new(query, AttemptId::new(n).unwrap()).unwrap();
            let node_execution =
                NodeExecutionRef::new(execution, coordinator_process_id(), process);
            ProcessMemoryAttempt {
                node_execution,
                target: Some(ProcessMemoryTarget {
                    node_execution,
                    task: TaskIdentity::new(
                        execution,
                        StageId::new(1).unwrap(),
                        TaskId::new(1).unwrap(),
                        process,
                    ),
                    payload: PayloadId(n),
                }),
            }
        }

        #[test]
        fn process_memory_ranks_posted_minus_pending_once_per_query_on_each_round() {
            let process = worker_process_id();
            const G: i64 = 1 << 30;
            let balances = vec![
                (ExternalRef::new(1, 7), 4 * G, (3 * G) as u64),
                (ExternalRef::new(2, 7), 7 * G / 2, 0),
                (ExternalRef::new(3, 7), 2 * G, 0),
                (ExternalRef::new(4, 7), 8 * G, 0),
                (ExternalRef::new(5, 7), 1, 2),
                (ExternalRef::new(6, 7), -1, 0),
                (ExternalRef::new(7, 7), 2, 2),
            ];
            let q2 = QueryId::new(2, 7);
            let first = attempt(process, q2, 1);
            let second = attempt(process, q2, 2);
            // At the next permitted round the original account can still
            // hold all 3.5 GiB. Recheck each attempt without crediting a stop.
            for (live, expected) in [(2, (2, 1)), (1, (2, 2)), (0, (3, 1))] {
                let mut visits = Vec::new();
                let (report, address) = select(process, balances.clone(), |query| {
                    visits.push(query.high());
                    let key = query.high();
                    if query == q2 {
                        return vec![
                            (
                                (key, 1),
                                ProcessMemoryAttempt {
                                    target: first.target.filter(|_| live == 2),
                                    ..first
                                },
                            ),
                            (
                                (key, 2),
                                ProcessMemoryAttempt {
                                    target: second.target.filter(|_| live > 0),
                                    ..second
                                },
                            ),
                        ];
                    }
                    let mut one = attempt(process, query, 1);
                    if key == 4 {
                        one.target = None;
                    }
                    vec![((key, 1), one)]
                });
                assert_eq!(visits, [1, 2, 3, 4]);
                assert_eq!(address, Some(expected));
                assert_eq!(report.candidates.len(), 4);
                assert_eq!(report.candidates[1].attempts.len(), 2);
                assert_eq!(report.candidates[1].estimated_bytes, (7 * G / 2) as u64);
                if live > 0 {
                    assert_eq!(
                        report.selected,
                        if live == 2 {
                            first.target
                        } else {
                            second.target
                        }
                    );
                }
            }
        }

        #[test]
        fn process_memory_tie_uses_both_query_halves_and_rejects_replacement_processes() {
            let process = worker_process_id();
            let balances = vec![
                (ExternalRef::new(1, 3), 5, 0),
                (ExternalRef::new(u64::MAX, 4), 5, 0),
                (ExternalRef::new(u64::MAX, 3), 7, 2),
            ];
            let (report, address) = select(process, balances.clone(), |q| {
                vec![(q, attempt(process, q, 1))]
            });
            assert_eq!(address, Some(QueryId::new(-1, 3)));
            assert_eq!(report.selected.unwrap().task.worker_process_id(), process);
            let replacement = worker_process_id();
            let (report, address) =
                select(process, balances, |q| vec![(q, attempt(replacement, q, 1))]);
            assert!(address.is_none() && report.selected.is_none() && report.submission.is_none());
            assert_eq!(report.outcome, ProcessMemoryOutcome::NoTarget);
        }
    }
}
use crate::control_runtime::request_endpoint::{runtime_generation, runtime_reservation};
