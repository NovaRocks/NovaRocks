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

//! The shared directory stores addresses; each original NodeExecution owns its own lock.

use super::{NodeExecutionHostError, NodeExecutionHostRecord, WorkerAction, WorkerActor};
use crate::control_runtime::node_execution_host::OwnerFenceDelivery;
use novarocks_control_runtime::actor_turn::{ActorHostTurn, ActorRegistration, EffectTicket};
use novarocks_control_runtime_core::identity::ActorId;
use novarocks_execution_types::NodeExecutionRef;
use novarocks_worker_decisions::control::ControlEffect;
use std::{
    collections::BTreeMap,
    ops::{Deref, DerefMut},
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
};

struct NodeExecutionCell {
    node_execution: NodeExecutionRef,
    registration: ActorRegistration,
    host: Mutex<Option<NodeExecutionHostRecord>>,
}
/// An address never grants a second owner, admission, or an exit fact.
#[derive(Clone)]
pub(crate) struct NodeExecutionHostAddress(Arc<NodeExecutionCell>);
pub(crate) struct NodeExecutionHostGuard<'a>(MutexGuard<'a, Option<NodeExecutionHostRecord>>);
impl Deref for NodeExecutionHostGuard<'_> {
    type Target = NodeExecutionHostRecord;
    fn deref(&self) -> &Self::Target {
        self.0
            .as_ref()
            .expect("locked original NodeExecution owner")
    }
}
impl DerefMut for NodeExecutionHostGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.0
            .as_mut()
            .expect("locked original NodeExecution owner")
    }
}
impl NodeExecutionHostGuard<'_> {
    /// Keep this same cell locked until its original parent owner has moved
    /// to Root. A concurrent Root lookup then sees either owner, never a gap.
    pub(in crate::control_runtime) fn take_for_parent(&mut self) -> NodeExecutionHostRecord {
        self.0
            .take()
            .expect("same original NodeExecution parent owner")
    }
}
impl NodeExecutionHostAddress {
    pub(super) fn new(host: NodeExecutionHostRecord) -> Self {
        Self(Arc::new(NodeExecutionCell {
            node_execution: host.identity(),
            registration: host.registration().clone(),
            host: Mutex::new(Some(host)),
        }))
    }
    pub(crate) fn node_execution(&self) -> NodeExecutionRef {
        self.0.node_execution
    }
    pub(in crate::control_runtime) fn registration(&self) -> &ActorRegistration {
        &self.0.registration
    }
    pub(crate) fn lock(&self) -> Option<NodeExecutionHostGuard<'_>> {
        let host = self
            .0
            .host
            .lock()
            .expect("original NodeExecution owner lock");
        host.is_some().then_some(NodeExecutionHostGuard(host))
    }
    /// A management observation never waits for an actor/host turn.
    pub(in crate::control_runtime) fn try_lock(&self) -> Option<NodeExecutionHostGuard<'_>> {
        let host = self.0.host.try_lock().ok()?;
        host.is_some().then_some(NodeExecutionHostGuard(host))
    }
    #[cfg(test)]
    pub(super) fn take(&self) -> Option<NodeExecutionHostRecord> {
        // Returning the value moves its actual custody out of the cell. No
        // resource or foreign destructor executes under the directory lock.
        self.0
            .host
            .lock()
            .expect("original NodeExecution owner lock")
            .take()
    }
    fn same_origin(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
#[derive(Default)]
pub(super) struct DirectoryState {
    pub node_executions: BTreeMap<NodeExecutionRef, NodeExecutionHostAddress>,
    pub actors: BTreeMap<ActorId, NodeExecutionRef>,
    pub executions: BTreeMap<novarocks_execution_types::QueryExecutionId, NodeExecutionRef>,
}
/// Clone this handle before a host turn; lookup releases the short directory
/// lock before any caller locks the addressed NodeExecution's original inventory.
#[derive(Clone, Default)]
pub(crate) struct NodeExecutionDirectory(Arc<Mutex<DirectoryState>>, Arc<AtomicU64>);
impl NodeExecutionDirectory {
    /// Both sparse indices must be empty before the process owner can retire.
    /// This observes actual address inventory, never a NodeExecution's exit fact.
    pub(crate) fn is_empty(&self) -> bool {
        let state = self.state();
        state.node_executions.is_empty() && state.actors.is_empty() && state.executions.is_empty()
    }
    /// Neutral address inventory only; it grants no execution capacity and
    /// proves no NodeExecution/Scope exit.
    pub(in crate::control_runtime) fn len(&self) -> usize {
        self.state().node_executions.len()
    }
    pub(super) fn live_task_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.1)
    }
    pub(in crate::control_runtime) fn live_tasks(&self) -> u64 {
        self.1.load(Ordering::Relaxed)
    }
    pub(super) fn state(&self) -> MutexGuard<'_, DirectoryState> {
        self.0.lock().expect("NodeExecution address directory lock")
    }
    pub(crate) fn node_execution(
        &self,
        node_execution: NodeExecutionRef,
    ) -> Option<NodeExecutionHostAddress> {
        self.state().node_executions.get(&node_execution).cloned()
    }
    /// Task wire identities omit the Coordinator process. Resolve that component
    /// only from this exact held execution's original NodeExecution, never by scan or
    /// by inventing a Coordinator identity from the Task.
    pub(crate) fn task_node_execution(
        &self,
        task: novarocks_execution_types::TaskIdentity,
    ) -> Option<NodeExecutionRef> {
        let state = self.state();
        let node_execution = *state.executions.get(&task.query_execution_id())?;
        task.verify_node_execution(node_execution).ok()?;
        Some(node_execution)
    }
    /// The Root dispatcher can release its own inventory lock before this
    /// target handoff. The caller retains its original effect ticket, and a
    /// missing target is a refusal rather than a fabricated fence receipt.
    pub(crate) fn handoff_owner_fence(
        &self,
        ticket: &EffectTicket<WorkerAction>,
    ) -> Result<OwnerFenceDelivery, NodeExecutionHostError> {
        let WorkerAction::Control {
            effect: ControlEffect::AbortNodeExecution { node_execution, .. },
            ..
        } = &ticket.effect
        else {
            return Err(NodeExecutionHostError::WrongEffect);
        };
        let address = self
            .node_execution(*node_execution)
            .ok_or(NodeExecutionHostError::WrongNodeExecution)?;
        let mut host = address
            .lock()
            .ok_or(NodeExecutionHostError::WrongNodeExecution)?;
        host.handoff_owner_fence(ticket)
    }
    pub(crate) fn host_turn(
        &self,
        turn: &ActorHostTurn<WorkerActor>,
    ) -> Option<NodeExecutionHostAddress> {
        let state = self.state();
        let node_execution = state.actors.get(&turn.actor())?;
        state
            .node_executions
            .get(node_execution)
            .filter(|address| turn.matches_registration(&address.0.registration))
            .cloned()
    }
    pub(in crate::control_runtime) fn remove_original(&self, address: &NodeExecutionHostAddress) {
        let mut state = self.state();
        let node_execution = address.node_execution();
        assert!(
            state
                .node_executions
                .get(&node_execution)
                .is_some_and(|original| original.same_origin(address)),
            "only the same physically removed NodeExecution can leave its directory"
        );
        state.node_executions.remove(&node_execution);
        assert_eq!(
            state
                .executions
                .remove(&node_execution.query_execution_id()),
            Some(node_execution)
        );
        assert_eq!(
            state.actors.remove(&address.0.registration.actor()),
            Some(node_execution)
        );
    }
}

impl NodeExecutionDirectory {
    /// This index is ordered by both query halves and then the attempt.
    /// Only matching addresses escape the directory lock, in attempt order.
    pub(in crate::control_runtime) fn query_addresses(
        &self,
        query: novarocks_execution_types::QueryId,
    ) -> Vec<NodeExecutionHostAddress> {
        use novarocks_execution_types::{AttemptId, QueryExecutionId};
        let Ok(first) = QueryExecutionId::new(query, AttemptId::new(1).unwrap()) else {
            return Vec::new();
        };
        let state = self.state();
        state
            .executions
            .range(first..)
            .take_while(|(execution, _)| execution.query_id() == query)
            .map(|(_, node_execution)| state.node_executions[node_execution].clone())
            .collect()
    }

    /// Copy actual metadata addresses under the short directory lock only.
    /// A published cell's original owner is taken before its address is removed.
    pub(in crate::control_runtime) fn try_census_addresses(
        &self,
    ) -> Option<Vec<NodeExecutionHostAddress>> {
        let state = self.0.try_lock().ok()?;
        Some(state.node_executions.values().cloned().collect())
    }
    /// No NodeExecution lock is held here. Same-ID replacement cannot reuse a cell
    /// while the original metadata address remains in the observed list.
    pub(in crate::control_runtime) fn census_addresses_unchanged(
        &self,
        original: &[NodeExecutionHostAddress],
    ) -> bool {
        let Ok(state) = self.0.try_lock() else {
            return false;
        };
        state.node_executions.len() == original.len()
            && original.iter().all(|address| {
                state
                    .node_executions
                    .get(&address.node_execution())
                    .is_some_and(|current| current.same_origin(address))
            })
    }
}
