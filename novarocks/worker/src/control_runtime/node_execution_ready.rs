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

//! An original NodeExecution's host wake is only registration-qualified metadata.
//! Common owns its one host ready queue; there is no NodeExecution scheduler here.

use super::actors::WorkerActor;
#[cfg(test)]
use novarocks_control_runtime::transaction::RuntimeError;
use novarocks_control_runtime::{
    actor_turn::{ActorRegistration, ActorRuntime, ActorTurnError},
    transaction::ScopeHandle,
};
use novarocks_execution_types::NodeExecutionRef;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum NodeExecutionReadyError {
    Duplicate,
    ActorTurn(ActorTurnError),
    #[cfg(test)]
    Runtime(RuntimeError),
}
struct Endpoint {
    runtime: ActorRuntime<WorkerActor>,
    node_execution: NodeExecutionRef,
    _scope: ScopeHandle,
    registration: ActorRegistration,
    version: AtomicU64,
    work_failed: AtomicBool,
}
/// Clones retain only the original address. They grant no Work, capacity,
/// publication, physical exit, or a second host dispatch claim.
#[derive(Clone)]
pub(crate) struct NodeExecutionReadyNotice(Arc<Endpoint>);
impl NodeExecutionReadyNotice {
    pub(super) fn for_registered(
        runtime: &ActorRuntime<WorkerActor>,
        node_execution: NodeExecutionRef,
        scope: &ScopeHandle,
        registration: &ActorRegistration,
    ) -> Result<Self, NodeExecutionReadyError> {
        if !registration.matches_scope(scope) {
            return Err(NodeExecutionReadyError::ActorTurn(
                ActorTurnError::EffectTicketOriginMismatch,
            ));
        }
        runtime
            .validate_registration(registration)
            .map_err(NodeExecutionReadyError::ActorTurn)?;
        Ok(Self(Arc::new(Endpoint {
            runtime: runtime.clone(),
            node_execution,
            _scope: scope.clone(),
            registration: registration.clone(),
            version: AtomicU64::new(0),
            work_failed: AtomicBool::new(false),
        })))
    }
    #[cfg(test)]
    pub(crate) fn same_origin(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
    /// Read only the original runtime and actor registration binding. Public
    /// actor or Scope numbers alone cannot identify this notice's owner.
    pub(super) fn matches_registration(
        &self,
        runtime: &ActorRuntime<WorkerActor>,
        registration: &ActorRegistration,
    ) -> bool {
        self.0.runtime.same_runtime(runtime) && self.0.registration.same_registration(registration)
    }
    pub(crate) fn node_execution(&self) -> NodeExecutionRef {
        self.0.node_execution
    }
    /// Wake ordering only. Neither this revision nor a comparison authorizes
    /// admission, a callback, publication, or any resource exit.
    pub(super) fn version(&self) -> u64 {
        self.0.version.load(Ordering::Acquire)
    }
    pub(super) fn work_failed(&self) {
        if !self.0.work_failed.swap(true, Ordering::AcqRel) {
            self.notify();
        }
    }
    pub(super) fn has_work_failure(&self) -> bool {
        self.0.work_failed.load(Ordering::Acquire)
    }
    pub(super) fn notify(&self) {
        self.0
            .version
            .try_update(Ordering::Release, Ordering::Relaxed, |version| {
                version.checked_add(1)
            })
            .unwrap_or_else(|_| std::process::abort());
        match self.0.runtime.notify_host_actor(&self.0.registration) {
            Ok(())
            | Err(ActorTurnError::UnknownActor | ActorTurnError::EffectTicketOriginMismatch) => {}
            Err(_) => std::process::abort(),
        }
    }
    /// Actual Scope removal closes this source's useful lifetime. This check
    /// never retires Work, revokes another producer, or refunds any fee.
    #[cfg(test)]
    pub(super) fn unregister_removed(&self) -> Result<(), NodeExecutionReadyError> {
        match self.0._scope.gates() {
            Err(RuntimeError::UnknownScope) => Ok(()),
            Ok(_) => Err(NodeExecutionReadyError::Runtime(
                RuntimeError::ScopeNotRetired,
            )),
            Err(error) => Err(NodeExecutionReadyError::Runtime(error)),
        }
    }
}
