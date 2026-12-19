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

//! The pure protocol's synchronous capacity port. There is one ledger; this
//! adapter keeps only its still-unbound guards, never another set of counters.

use crate::control_runtime_policy::{PolicyError, StorageNeed};
use novarocks_control_runtime::{
    obligation::StepRegistration,
    transaction::{RuntimeError, ScopeHandle},
};
use novarocks_control_runtime_core::{
    capacity::{ReservationResources, ResourceVector},
    identity::{Generation, ReservationId, WorkId},
    owned_storage::OwnedSlotNeed,
    scope::{WorkAdmission, WorkKind},
};
use novarocks_execution_types::{NodeExecutionRef, OperationOutcome};
use novarocks_worker_decisions::creation::{AdmissionNeed, AdmissionPort, AdmissionRefusal};
use std::collections::BTreeMap;

impl StorageNeed {
    pub(crate) fn resources(self) -> Result<ReservationResources, PolicyError> {
        Ok(ReservationResources::new(
            ResourceVector::default(),
            OwnedSlotNeed {
                inputs: self.inputs,
                batches: self.batches,
                effects: self.effects,
                cuts: self.cuts,
                replies: self.replies,
                completions: self.completions,
                captures: self.captures,
                work_headers: self.work,
            },
        ))
    }
}

/// The composition owner derives these from its admitted role inventory.
/// Creating and Accepted have separate storage vectors; neither can borrow
/// positions that belong to another Task or to a returned ingress permit.
#[derive(Clone, Debug)]
pub(crate) struct AdmissionStorage {
    pub loading: ReservationResources,
    pub accepted: ReservationResources,
    pub node_execution: ReservationResources,
}
impl AdmissionStorage {
    fn request(&self, need: AdmissionNeed) -> ReservationResources {
        match need {
            AdmissionNeed::Preparation { .. } => self.accepted.clone(),
            AdmissionNeed::NodeExecution { .. } => self.node_execution.clone(),
        }
    }
}

/// One actor's exact synchronous port. Only the actor mutates this map. The
/// guards remain visible in their runtime scope before the port returns.
pub(crate) struct ScopeAdmissionPort {
    scope: ScopeHandle,
    generation: Generation,
    node_execution: Option<NodeExecutionRef>,
    storage: AdmissionStorage,
    guards: BTreeMap<ReservationId, StepRegistration>,
    admission: WorkAdmission,
}
impl ScopeAdmissionPort {
    pub(crate) fn new(
        scope: ScopeHandle,
        generation: Generation,
        node_execution: Option<NodeExecutionRef>,
        storage: AdmissionStorage,
    ) -> Self {
        Self {
            scope,
            generation,
            node_execution,
            storage,
            guards: BTreeMap::new(),
            admission: WorkAdmission::External,
        }
    }
    /// Existing node execution responsibility admits its drain work even after the
    /// process closes external intake. The actual ledger validates this parent.
    pub(crate) fn with_parent(mut self, parent: WorkId) -> Self {
        self.admission = WorkAdmission::Derived(parent);
        self
    }

    /// Transfers the same reservations to the step/batch custodian. These
    /// cannot be dropped as unused after a queue/capture has been bound.
    pub(crate) fn take_guards(&mut self) -> Vec<StepRegistration> {
        std::mem::take(&mut self.guards).into_values().collect()
    }
}
impl AdmissionPort for ScopeAdmissionPort {
    fn try_reserve(
        &mut self,
        need: AdmissionNeed,
    ) -> Result<std::num::NonZeroU64, AdmissionRefusal> {
        let node_execution = match need {
            AdmissionNeed::Preparation { node_execution, .. }
            | AdmissionNeed::NodeExecution { node_execution, .. } => node_execution,
        };
        if let Some(bound) = self.node_execution {
            assert_eq!(
                bound, node_execution,
                "scope admission exact node execution binding"
            );
        }
        let resources = self.storage.request(need);
        let reserved = self.scope.reserve_next(
            self.generation,
            resources,
            WorkKind::Business,
            self.admission,
        );
        let guard = match reserved {
            Ok(guard) => guard,
            Err(RuntimeError::CapacityDenied(_)) => {
                return Err(OperationOutcome::ResourceExhausted.into());
            }
            Err(error) => {
                // A normal close is decided by the core before closing its
                // scope gate; a dead owner cannot execute another core step.
                // Other failures here indicate broken composition/ledger
                // invariants, not application capacity or a retryable verdict.
                tracing::error!(
                    ?error,
                    "control admission lost its live scope or capacity invariant"
                );
                std::process::abort();
            }
        };
        let id = guard.reservation_id();
        assert!(self.guards.insert(id, guard).is_none());
        Ok(std::num::NonZeroU64::new(id.get()).expect("registered reservation"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use novarocks_control_runtime::transaction::RuntimeLedger;
    use novarocks_execution_types::TaskIdentity;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};

    fn node_execution() -> NodeExecutionRef {
        NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(391, 392), AttemptId::new(1).unwrap()).unwrap(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        )
    }
    fn task(node_execution: NodeExecutionRef) -> TaskIdentity {
        TaskIdentity::new(
            node_execution.query_execution_id(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            node_execution.worker_process_id(),
        )
    }
    fn generation() -> Generation {
        Generation::new(1).unwrap()
    }
    fn storage() -> AdmissionStorage {
        let resource = StorageNeed::causal_cut_storage(true).resources().unwrap();
        AdmissionStorage {
            loading: resource.clone(),
            accepted: resource.clone(),
            node_execution: resource,
        }
    }
    fn port(ledger: &RuntimeLedger, node_execution: NodeExecutionRef) -> ScopeAdmissionPort {
        ScopeAdmissionPort::new(
            ledger.open_scope_next(None, generation()).unwrap(),
            generation(),
            Some(node_execution),
            storage(),
        )
    }
    fn preparing(node_execution: NodeExecutionRef) -> AdmissionNeed {
        AdmissionNeed::Preparation {
            node_execution,
            task: task(node_execution),
            generation: crate::control_runtime::request_endpoint::local_key(generation().get()),
            bytes: 14,
        }
    }

    #[test]
    fn a_successful_guard_is_scope_visible_before_return_and_bound_storage_waits_for_real_exit() {
        let ledger = RuntimeLedger::new(ResourceVector::default());
        let node_execution = node_execution();
        let mut port = port(&ledger, node_execution);
        port.try_reserve(preparing(node_execution)).unwrap();
        assert_eq!(port.scope.snapshot().unwrap().work, 1);
        let mut guards = port.take_guards();
        let (mut work, mut bundle) = guards.pop().unwrap().bind(WorkKind::Business).unwrap();
        let resources = bundle.resources().unwrap();
        work.start().unwrap();
        port.scope.close_external().unwrap();
        work.body_exited().unwrap();
        assert!(!port.scope.snapshot().unwrap().join_ready);
        work.captures_exited().unwrap();
        ledger.reap_ready(1).unwrap();
        assert!(port.scope.snapshot().unwrap().join_ready);
        assert!(!port.scope.snapshot().unwrap().retirement_ready);
        bundle.release_quota(&resources.quota).unwrap();
        bundle.finish().unwrap();
        assert!(port.scope.snapshot().unwrap().retirement_ready);
        ledger.remove_scope(port.scope.id()).unwrap();
    }

    #[test]
    fn competing_node_executions_take_independent_original_work() {
        let ledger = RuntimeLedger::new(ResourceVector::default());
        let first = node_execution();
        let second = NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(393, 394), AttemptId::new(1).unwrap()).unwrap(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            first.worker_process_id(),
        );
        let mut a = port(&ledger, first);
        let mut b = port(&ledger, second);
        let gate = std::sync::Arc::new(std::sync::Barrier::new(3));
        let ga = gate.clone();
        let gb = gate.clone();
        let a = std::thread::spawn(move || {
            ga.wait();
            let result = a.try_reserve(preparing(first));
            (a, result)
        });
        let b = std::thread::spawn(move || {
            gb.wait();
            let result = b.try_reserve(preparing(second));
            (b, result)
        });
        gate.wait();
        let (mut a, ar) = a.join().unwrap();
        let (mut b, br) = b.join().unwrap();
        ar.unwrap();
        br.unwrap();
        assert_eq!(a.scope.snapshot().unwrap().work, 1);
        assert_eq!(b.scope.snapshot().unwrap().work, 1);
        drop(a.take_guards());
        drop(b.take_guards());
        for port in [a, b] {
            port.scope.close_external().unwrap();
            ledger.remove_scope(port.scope.id()).unwrap();
        }
        assert!(ledger.is_empty());
    }

    #[test]
    fn external_requests_in_two_scopes_own_independent_storage() {
        use crate::control_runtime::control_request::CONTROL_REQUEST_STORAGE;
        let ledger = RuntimeLedger::new(ResourceVector::default());
        let first = ledger.open_scope_next(None, generation()).unwrap();
        let second = ledger.open_scope_next(None, generation()).unwrap();
        let resources = CONTROL_REQUEST_STORAGE.resources().unwrap();
        let (mut work, capacity) = first
            .reserve_next(
                generation(),
                resources.clone(),
                WorkKind::Cleanup,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Cleanup)
            .unwrap();
        work.start().unwrap();
        let (mut first_work, mut first_storage) = (work, capacity);
        let (mut work, mut capacity) = second
            .reserve_next(
                generation(),
                resources.clone(),
                WorkKind::Cleanup,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Cleanup)
            .unwrap();
        work.start().unwrap();
        first_work.body_exited().unwrap();
        first_work.captures_exited().unwrap();
        assert_eq!(ledger.reap_scope_ready(first.id(), 1).unwrap(), 1);
        first_storage.finish().unwrap();
        work.body_exited().unwrap();
        work.captures_exited().unwrap();
        assert_eq!(ledger.reap_scope_ready(second.id(), 1).unwrap(), 1);
        capacity.release_quota(&resources.quota).unwrap();
        capacity.finish().unwrap();
        for scope in [first, second] {
            scope.close_external().unwrap();
            ledger.remove_scope(scope.id()).unwrap();
        }
        assert!(ledger.is_empty());
    }
}
