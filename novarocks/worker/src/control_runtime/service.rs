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

//! The Worker host owner holds the actual NodeExecution and Task inventories.
//! Protocol decisions and synchronous admission stay in the registered actors;
//! host executors borrow no mutable Core and never hold this owner while
//! invoking a connector. Transport facades and driver composition use this same
//! inventory. This module does not make bootstrap equivalent to Active or exit.

mod directory;
pub(crate) use directory::{NodeExecutionDirectory, NodeExecutionHostAddress};

#[cfg(test)]
use novarocks_control_runtime::actor_turn::ActorTurnError;

use super::{
    actors::{WorkerAction, WorkerActor},
    host_executor::HostExecutorLimits,
    node_execution_executors::{
        NodeExecutionExecutorStartError, NodeExecutionExecutorStartRefusal, NodeExecutionExecutors,
    },
    node_execution_host::{
        NodeExecutionHostBinding, NodeExecutionHostError, NodeExecutionHostRecord,
        NodeExecutionHostRefusal,
    },
    process_control::RegisteredControl,
};
use novarocks_control_runtime::{
    actor_turn::{ActorRuntime, EffectTicket},
    obligation::WorkChildAuthority,
    transaction::RuntimeLedger,
};
use novarocks_control_runtime_core::identity::ActorId;
use novarocks_execution_types::NodeExecutionRef;
use novarocks_worker_decisions::control::ControlEffect;

#[derive(Debug)]
pub(crate) enum ServiceHostError {
    #[cfg(test)]
    ActorTurn(ActorTurnError),
    WrongEffect,
    NodeExecutionAlreadyOwned,
    ActorAlreadyOwned,
    NodeExecution(NodeExecutionHostRefusal),
}

impl std::fmt::Display for ServiceHostError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            #[cfg(test)]
            Self::ActorTurn(error) => write!(f, "Worker service driver failed: {error}"),
            Self::WrongEffect => f.write_str("Worker service received a different effect"),
            Self::NodeExecutionAlreadyOwned => {
                f.write_str("Worker service already owns this NodeExecution")
            }
            Self::ActorAlreadyOwned => f.write_str("Worker service already owns this actor"),
            Self::NodeExecution(original) => write!(
                f,
                "Worker service NodeExecution admission failed: {}",
                original.error
            ),
        }
    }
}
impl std::error::Error for ServiceHostError {}

/// One process-owned host inventory. Construction receives the same actual
/// runtime and ledger as its admitted Control actor; it allocates no quota,
/// issues no ticket and creates no second protocol decision path.
///
/// Scope/bootstrap completion precedes transport publication. The caller keeps
/// internal actor registration open until every admitted bootstrap and reliable
/// output role has transferred, even after external request intake closes.
/// Physical executor close follows producer drain, rather than replacing it.
pub(crate) struct WorkerService {
    runtime: ActorRuntime<WorkerActor>,
    ledger: RuntimeLedger,
    control: ActorId,
    process_source_parent: WorkChildAuthority,
    directory: NodeExecutionDirectory,
    node_execution_executors_started: bool,
}
impl WorkerService {
    pub(super) fn from_registered_control(registered: RegisteredControl) -> Self {
        let (runtime, ledger, control, process_source_parent) = registered.into_parts();
        Self::from_inventory(runtime, ledger, control, process_source_parent)
    }
    /// Component fixtures attach their separately paid Control inventories.
    /// Production construction requires the original registration evidence.
    #[cfg(test)]
    pub(crate) fn from_admitted_control(
        runtime: ActorRuntime<WorkerActor>,
        ledger: RuntimeLedger,
        control: ActorId,
        actual_root_parent: &novarocks_control_runtime::obligation::WorkObligation,
    ) -> Self {
        let process_source_parent = actual_root_parent
            .child_authority()
            .expect("the fixture holds the original Root baseline Work");
        Self::from_inventory(runtime, ledger, control, process_source_parent)
    }
    fn from_inventory(
        runtime: ActorRuntime<WorkerActor>,
        ledger: RuntimeLedger,
        control: ActorId,
        process_source_parent: WorkChildAuthority,
    ) -> Self {
        Self {
            node_execution_executors_started: false,
            runtime,
            ledger,
            control,
            process_source_parent,
            directory: NodeExecutionDirectory::default(),
        }
    }
    pub(super) fn ledger(&self) -> &RuntimeLedger {
        &self.ledger
    }
    pub(crate) fn runtime(&self) -> &ActorRuntime<WorkerActor> {
        &self.runtime
    }
    pub(crate) fn start_node_execution_executors(
        &mut self,
        materialization: HostExecutorLimits,
        cleanup: HostExecutorLimits,
        capacity: super::task_capacity::TaskCapacitySignal,
    ) -> Result<NodeExecutionExecutors, NodeExecutionExecutorStartRefusal> {
        if std::mem::replace(&mut self.node_execution_executors_started, true) {
            return Err(NodeExecutionExecutorStartRefusal {
                error: NodeExecutionExecutorStartError::AlreadyStarted,
                owner: None,
            });
        }
        NodeExecutionExecutors::start(
            self.runtime.clone(),
            self.control,
            materialization,
            cleanup,
            capacity,
        )
    }

    /// Take only a real committed Materialize effect's original NodeExecution guard.
    /// A refusal after binding returns the same partial resource inventory;
    /// the caller must retain it in its actual failure/cleanup owner. Shared
    /// admission-binding invariants are process failures, not query refusals.
    pub(crate) fn adopt_node_execution(
        &mut self,
        ticket: &EffectTicket<WorkerAction>,
        binding: NodeExecutionHostBinding,
    ) -> Result<(), ServiceHostError> {
        let node_execution = match &ticket.effect {
            WorkerAction::Control {
                effect: ControlEffect::Materialize { node_execution, .. },
                ..
            } if ticket.actor == self.control => *node_execution,
            _ => return Err(ServiceHostError::WrongEffect),
        };
        // Registration and publication are one directory transaction. A host
        // poller cannot resolve the newly registered actor before its original
        // NodeExecution cell has been published here.
        let mut directory = self.directory.state();
        if directory.node_executions.contains_key(&node_execution)
            || directory
                .executions
                .contains_key(&node_execution.query_execution_id())
        {
            return Err(ServiceHostError::NodeExecutionAlreadyOwned);
        }
        if directory.actors.contains_key(&binding.actor) || binding.actor == self.control {
            return Err(ServiceHostError::ActorAlreadyOwned);
        }
        let mut host = NodeExecutionHostRecord::adopt(
            &self.runtime,
            &self.ledger,
            ticket,
            binding,
            self.process_source_parent.clone(),
        )
        .map_err(ServiceHostError::NodeExecution)?;
        if let Err(error) = host.register_ready() {
            let (resources, tasks) = host.into_resources();
            assert!(tasks.is_empty(), "a bootstrap has not captured Task work");
            return Err(ServiceHostError::NodeExecution(NodeExecutionHostRefusal {
                error: NodeExecutionHostError::Ready(error),
                resources: Some(Box::new(resources)),
            }));
        }
        assert_eq!(host.identity(), node_execution);
        host.bind_live_task_counter(self.directory.live_task_counter());
        assert!(
            directory
                .executions
                .insert(node_execution.query_execution_id(), node_execution)
                .is_none()
        );
        assert!(
            directory
                .actors
                .insert(host.actor(), node_execution)
                .is_none()
        );
        assert!(
            directory
                .node_executions
                .insert(node_execution, NodeExecutionHostAddress::new(host))
                .is_none()
        );
        Ok(())
    }

    pub(crate) fn directory(&self) -> NodeExecutionDirectory {
        self.directory.clone()
    }
    pub(crate) fn node_execution(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Option<NodeExecutionHostAddress> {
        self.directory.node_execution(node_execution)
    }
    /// Move the original owner for component tests which directly hold its
    /// removal effect. The returned owner retains all physical obligations.
    #[cfg(test)]
    pub(crate) fn take_removing_node_execution(
        &mut self,
        ticket: &EffectTicket<WorkerAction>,
    ) -> Result<Option<NodeExecutionHostRecord>, ServiceHostError> {
        self.runtime
            .validate_effect_ticket(ticket)
            .map_err(ServiceHostError::ActorTurn)?;
        let node_execution = match &ticket.effect {
            WorkerAction::Control {
                effect: ControlEffect::RemoveHost { node_execution },
                ..
            } if ticket.actor == self.control => *node_execution,
            _ => return Err(ServiceHostError::WrongEffect),
        };
        let Some(address) = self.node_execution(node_execution) else {
            return Ok(None);
        };
        let owner = address.take();
        if owner.is_some() {
            self.directory.remove_original(&address);
        }
        Ok(owner)
    }
}
