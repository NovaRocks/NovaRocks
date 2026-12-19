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

//! A Task observation changes read authority once, from its actual live port
//! to the final neutral facts. Readers never retain a rich Task projection.

use crate::task_port::{TaskNeutralObservation, TaskRuntimePort};
use novarocks_control_runtime::{
    obligation::WorkObligation,
    transaction::{RuntimeError, ScopeHandle},
};
use novarocks_control_runtime_core::identity::WorkId;
use novarocks_execution_types::TaskIdentity;
use std::sync::{Arc, Mutex, Weak};

pub(crate) type TaskReadSnapshot = TaskNeutralObservation;
#[derive(Debug)]
pub enum TaskReadError {
    OwnerMissing,
    WorkStillLive,
    ProtocolStillLive,
    SourcesStillHeld,
    ExecutionStillBorrowable,
    ConflictingSeal,
    HostInventoryStillLive,
    Runtime(RuntimeError),
}

/// A read-only binding outlives executable Work and may be retained by node execution
/// feedback/statistics observers. Its live owner is weak; its sealed value is
/// neutral and owns neither source, runtime, callback nor capacity authority.
pub(crate) struct TaskReadBinding {
    identity: TaskIdentity,
    owner: Weak<TaskRuntimePort>,
    sealed: Mutex<Option<Arc<TaskReadSnapshot>>>,
}
impl TaskReadBinding {
    pub(crate) const fn identity(&self) -> TaskIdentity {
        self.identity
    }
    fn sealed(&self) -> Option<Arc<TaskReadSnapshot>> {
        self.sealed
            .lock()
            .expect("Task neutral read authority")
            .clone()
    }
    pub(crate) fn snapshot(&self) -> Result<Arc<TaskReadSnapshot>, TaskReadError> {
        if let Some(sealed) = self.sealed() {
            return Ok(sealed);
        }
        if let Some(owner) = self.owner.upgrade() {
            // No rich Arc escapes the publication borrow. Only known neutral
            // fields are copied, and no read-authority lock encloses port Drop.
            // A reader that borrowed before sealing may observe its real live
            // snapshot; readers after sealing always use the sealed authority.
            return Ok(Arc::new(owner.observe_neutral()));
        }
        // Sealing can race the failed weak upgrade. Never fabricate Created,
        // terminal or convergence facts when no authority actually exists.
        self.sealed().ok_or(TaskReadError::OwnerMissing)
    }
}

/// The exact original Task lifetime Work, kept with its observation issuer.
/// A foreign Work with numerically equal IDs cannot authorize the read handoff.
pub(crate) struct TaskLifetime {
    work: WorkObligation,
    read: Arc<TaskReadBinding>,
}
impl TaskLifetime {
    pub(crate) fn from_admitted(work: WorkObligation, port: &Arc<TaskRuntimePort>) -> Self {
        Self {
            work,
            read: Arc::new(TaskReadBinding {
                identity: port.identity(),
                owner: Arc::downgrade(port),
                sealed: Mutex::new(None),
            }),
        }
    }
    pub(crate) fn observation(&self) -> Arc<TaskReadBinding> {
        self.read.clone()
    }
    pub(crate) fn retirement_observer(
        &self,
    ) -> novarocks_control_runtime::obligation::WorkRetirementObserver {
        self.work.retirement_observer()
    }
    /// Borrow this owner's unique admitted Work; numeric identity alone does
    /// not grant child admission or authorize position transfer.
    pub(crate) fn work(&self) -> &WorkObligation {
        &self.work
    }
    pub(crate) const fn id(&self) -> WorkId {
        self.work.id()
    }
    pub(crate) fn scope(&self) -> &ScopeHandle {
        self.work.scope()
    }
    pub(crate) fn body_exited(&mut self) -> Result<(), RuntimeError> {
        self.work.body_exited()
    }
    pub(crate) fn captures_exited(&mut self) -> Result<(), RuntimeError> {
        self.work.captures_exited()
    }
    pub(crate) fn actual_exit_ready(&self) -> Result<bool, RuntimeError> {
        self.work.actual_exit_ready()
    }

    /// Necessary Work/projection gates only. The actual host inventory caller
    /// must first retire its causal inputs and all independent report legs.
    /// This method grants no physical exit and disposes no rich Task state.
    pub(super) fn seal_after_exit(&self) -> Result<Arc<TaskReadSnapshot>, TaskReadError> {
        if let Some(sealed) = self.read.sealed() {
            return Ok(sealed);
        }
        if !self
            .work
            .actual_exit_ready()
            .map_err(TaskReadError::Runtime)?
        {
            return Err(TaskReadError::WorkStillLive);
        }
        let owner = self
            .read
            .owner
            .upgrade()
            .ok_or(TaskReadError::OwnerMissing)?;
        let failed = self
            .work
            .scope()
            .gates()
            .map_err(TaskReadError::Runtime)?
            .failed;
        let actual = owner.observe_neutral();
        if !actual.convergence.retired() && !failed {
            return Err(TaskReadError::ProtocolStillLive);
        }
        // A failed Core may never author Retired. Actual host inventory and
        // Work exit still gate sealing; preserve its last neutral facts rather
        // than manufacturing convergence merely because failure occurred.
        let source_held = owner.publication().borrow().has_rich_source();
        if source_held || owner.ingress().retained_sources() != 0 {
            return Err(TaskReadError::SourcesStillHeld);
        }
        // Closing execution borrowing is a distinct earlier cleanup boundary.
        // Merely observing terminal status cannot stand in for that close.
        owner
            .prepare_source_retirement()
            .map_err(|_| TaskReadError::ExecutionStillBorrowable)?;
        let next = Arc::new(actual);
        let mut authority = self
            .read
            .sealed
            .lock()
            .expect("Task neutral read authority");
        match authority.as_ref() {
            Some(previous) if **previous != *next => Err(TaskReadError::ConflictingSeal),
            Some(previous) => Ok(previous.clone()),
            None => {
                *authority = Some(next.clone());
                Ok(next)
            }
        }
    }
}

/// One immutable publication per node execution. Receivers only own the
/// diagnostic value and a wakeup, never the execution host or the stream.
pub(crate) type FinalNodeExecutionResult =
    Result<crate::FinalNodeExecutionEvidence, novarocks_execution_types::OperationOutcome>;
pub(crate) type FinalInfoExpiry =
    Arc<std::sync::OnceLock<novarocks_worker_decisions::retention::RetentionOrigin>>;
pub(crate) type FinalNodeExecutionRead =
    tokio::sync::watch::Receiver<Option<FinalNodeExecutionResult>>;
/// Failure cleanup and a real sealing worker can finish concurrently.
/// Every early and late reader must observe the same first decision.
pub(crate) fn publish_final_node_execution(
    sender: &tokio::sync::watch::Sender<Option<FinalNodeExecutionResult>>,
    result: FinalNodeExecutionResult,
) -> bool {
    sender.send_if_modified(|value| {
        if value.is_some() {
            return false;
        }
        *value = Some(result);
        true
    })
}
pub(crate) async fn await_final_node_execution(
    mut read: FinalNodeExecutionRead,
    deadline: std::time::Instant,
) -> FinalNodeExecutionResult {
    use novarocks_execution_types::OperationOutcome;
    if std::time::Instant::now() >= deadline {
        return Err(OperationOutcome::OperationTimedOut);
    }
    let result = tokio::time::timeout_at(deadline.into(), read.wait_for(Option::is_some))
        .await
        .map_err(|_| OperationOutcome::OperationTimedOut)?
        .map_err(|_| OperationOutcome::Gone)?;
    result
        .as_ref()
        .expect("wait predicate required a published value")
        .clone()
}

#[cfg(test)]
mod tests;
