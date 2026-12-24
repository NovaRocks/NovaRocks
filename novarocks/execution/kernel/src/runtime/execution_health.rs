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
//! Neutral exit observations. A local execution owns its own first fault.
//! A Worker routes observations to the exact original Task without owning it.

use novarocks_execution_types::{NodeExecutionRef, TaskFailurePhase, TaskIdentity};
use novarocks_failure_types::FailureFact;
use std::{
    collections::BTreeMap,
    fmt,
    sync::{Arc, Mutex, OnceLock, Weak},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecutionExitOrigin {
    Task {
        identity: TaskIdentity,
        phase: TaskFailurePhase,
    },
    Local,
    TaskWithoutPhase(TaskIdentity),
    NodeExecution(NodeExecutionRef),
}

impl fmt::Display for ExecutionExitOrigin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Task { identity, phase } => {
                // TaskIdentity's current Display omits the attempt ordinal.
                // Supervision must distinguish the complete exact identity.
                let query = identity.query_execution_id();
                write!(
                    formatter,
                    "task(query={},attempt={},stage={},task={},backend={},phase={})",
                    query.query_id(),
                    query.attempt_id().get(),
                    identity.stage_id(),
                    identity.task_id(),
                    identity.worker_process_id(),
                    phase
                )
            }
            Self::Local => formatter.write_str("local"),
            Self::TaskWithoutPhase(task) => write!(formatter, "task({task})"),
            Self::NodeExecution(node_execution) => {
                write!(formatter, "node_execution({node_execution})")
            }
        }
    }
}

/// What the fault stopped. A failed execution may replace a derived peer
/// abort. A failed cleanup never decides the Task.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecutionExitStage {
    Execution,
    Cleanup,
}

/// Neutral facts only. Copying this record cannot prolong an originating
/// failure graph or any execution owner, and grants no Task conclusion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExecutionExitFault {
    origin: ExecutionExitOrigin,
    stage: ExecutionExitStage,
    fact: FailureFact,
}

impl ExecutionExitFault {
    pub const fn origin(self) -> ExecutionExitOrigin {
        self.origin
    }
    pub const fn stage(self) -> ExecutionExitStage {
        self.stage
    }
    pub const fn fact(self) -> FailureFact {
        self.fact
    }
}

impl fmt::Display for ExecutionExitFault {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "unresolved execution exit: origin={} stage={:?} class={:?} evidence={:?} reason={} row={:?} resource={:?} representation={:?}",
            self.origin,
            self.stage,
            self.fact.class(),
            self.fact.evidence(),
            self.fact.reason(),
            self.fact.row_position(),
            self.fact.resource(),
            self.fact.representation()
        )
    }
}

impl std::error::Error for ExecutionExitFault {}
impl novarocks_failure_types::FailureProjection for ExecutionExitFault {
    fn failure_fact(&self) -> FailureFact {
        self.fact
    }
}

/// A notification may run under the originating holder's lock. Implementations
/// only stage a Copy observation and wake their own prepaid host position.
pub trait ExecutionExitNotice: Send + Sync {
    fn unresolved(&self, fault: ExecutionExitFault);
}

type Routes = Mutex<BTreeMap<TaskIdentity, Weak<dyn ExecutionExitNotice>>>;

#[derive(Debug)]
pub struct ExecutionHealth {
    local: Option<OnceLock<ExecutionExitFault>>,
    routes: Routes,
}

impl Default for ExecutionHealth {
    fn default() -> Self {
        Self::new()
    }
}

impl ExecutionHealth {
    /// An isolated execution, with no service-wide supervision authority.
    pub const fn new() -> Self {
        Self {
            local: Some(OnceLock::new()),
            routes: Mutex::new(BTreeMap::new()),
        }
    }

    pub const fn for_worker() -> Self {
        Self {
            local: None,
            routes: Mutex::new(BTreeMap::new()),
        }
    }

    /// The original Task port owns this binding. A duplicate live identity
    /// means a Worker could no longer determine which owner to notify.
    pub fn register_task(
        self: &Arc<Self>,
        identity: TaskIdentity,
        notice: Weak<dyn ExecutionExitNotice>,
    ) -> Option<ExecutionExitRegistration> {
        let mut routes = self.routes.lock().expect("execution exit routes");
        if routes
            .get(&identity)
            .is_some_and(|old| old.strong_count() != 0)
        {
            return None;
        }
        routes.insert(identity, notice.clone());
        Some(ExecutionExitRegistration {
            health: self.clone(),
            identity,
            notice,
        })
    }

    pub fn report_unresolved(
        &self,
        origin: ExecutionExitOrigin,
        stage: ExecutionExitStage,
        fact: FailureFact,
    ) {
        let fault = ExecutionExitFault {
            origin,
            stage,
            fact,
        };
        if let Some(local) = &self.local {
            let _ = local.set(fault);
            return;
        }
        let identity = match origin {
            ExecutionExitOrigin::Task { identity, .. }
            | ExecutionExitOrigin::TaskWithoutPhase(identity) => identity,
            // NodeExecution failures use the original NodeExecution notice.
            ExecutionExitOrigin::NodeExecution(_) | ExecutionExitOrigin::Local => return,
        };
        let notice = self
            .routes
            .lock()
            .expect("execution exit routes")
            .get(&identity)
            .and_then(Weak::upgrade);
        if let Some(notice) = notice {
            notice.unresolved(fault);
        }
    }

    pub fn failure(&self) -> Option<ExecutionExitFault> {
        self.local.as_ref()?.get().copied()
    }

    pub fn is_healthy(&self) -> bool {
        self.failure().is_none()
    }
}

/// The route retains no Task, source, or execution resource. Removing an old
/// binding can never remove a successor's registration.
pub struct ExecutionExitRegistration {
    health: Arc<ExecutionHealth>,
    identity: TaskIdentity,
    notice: Weak<dyn ExecutionExitNotice>,
}
impl Drop for ExecutionExitRegistration {
    fn drop(&mut self) {
        let mut routes = self.health.routes.lock().expect("execution exit routes");
        if routes
            .get(&self.identity)
            .is_some_and(|notice| notice.ptr_eq(&self.notice))
        {
            routes.remove(&self.identity);
        }
    }
}
