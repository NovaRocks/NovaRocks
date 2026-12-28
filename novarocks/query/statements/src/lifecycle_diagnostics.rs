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

#[cfg(any(test, feature = "test-support", novarocks_dev_controls))]
use std::sync::Mutex;

pub use novarocks_coordination::diagnostics::rollup::{
    QueryLifecycleConvergenceSnapshot, RuntimeFilterTerminalRollupSnapshot,
    RuntimeFilterTerminalRollupUnavailable,
};
use novarocks_execution_types::QueryExecutionId;

/// Read-only diagnostic seam for frozen terminal evidence. It carries no
/// admission, scheduling, attempt, or query-outcome authority.
pub trait QueryLifecycleConvergenceReader: Send + Sync {
    fn latest_convergence_snapshot(&self) -> Option<QueryLifecycleConvergenceSnapshot>;
}

/// FE-local retained diagnostic projection shared by every task-protocol
/// producer. Query execution owners publish only after their own convergence;
/// management endpoints can observe this projection but cannot mutate it.
#[derive(Default)]
pub struct CoordinatorLifecycleDiagnostics {
    #[cfg(any(test, feature = "test-support", novarocks_dev_controls))]
    latest: Mutex<Option<Box<QueryLifecycleConvergenceSnapshot>>>,
    #[cfg(novarocks_dev_controls)]
    observer: std::sync::OnceLock<
        std::sync::Weak<crate::preparation_diagnostics::StatementObservationOwner>,
    >,
    #[cfg(any(test, feature = "test-support"))]
    whitebox: std::sync::atomic::AtomicBool,
    /// Every publication that was requested, observed or not.
    #[cfg(any(test, feature = "test-support"))]
    publications: Mutex<Vec<QueryLifecycleConvergenceSnapshot>>,
}
impl CoordinatorLifecycleDiagnostics {
    #[cfg(novarocks_dev_controls)]
    pub fn close_observation(&self) {
        if let Ok(mut latest) = self.latest.lock() {
            *latest = None;
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn activate(
        &self,
        owner: &std::sync::Arc<crate::preparation_diagnostics::StatementObservationOwner>,
    ) -> Result<(), String> {
        self.observer
            .set(std::sync::Arc::downgrade(owner))
            .map_err(|_| "lifecycle observation already installed".into())
    }
    #[cfg(novarocks_dev_controls)]
    pub fn root_observer_for_execution(
        &self,
        execution: QueryExecutionId,
    ) -> Option<crate::preparation_diagnostics::StatementObservationHandle> {
        self.observer
            .get()?
            .upgrade()?
            .root_observer_for_execution(execution)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn observe_every_execution(&self) {
        self.whitebox
            .store(true, std::sync::atomic::Ordering::Release);
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn publications(&self) -> Vec<QueryLifecycleConvergenceSnapshot> {
        self.publications.lock().unwrap().clone()
    }

    /// Whether a publication of this execution has a reader. Observers bind
    /// before activation, so the answer also holds when activation failed.
    pub fn observes(&self, execution: QueryExecutionId) -> bool {
        #[cfg(any(test, feature = "test-support"))]
        if self.whitebox.load(std::sync::atomic::Ordering::Acquire) {
            return true;
        }
        #[cfg(novarocks_dev_controls)]
        {
            self.root_observer_for_execution(execution).is_some()
        }
        #[cfg(not(novarocks_dev_controls))]
        {
            let _ = execution;
            false
        }
    }

    pub fn is_enabled(&self) -> bool {
        #[cfg(any(test, feature = "test-support"))]
        if self.whitebox.load(std::sync::atomic::Ordering::Acquire) {
            return true;
        }
        #[cfg(novarocks_dev_controls)]
        {
            self.observer
                .get()
                .and_then(std::sync::Weak::upgrade)
                .is_some_and(|owner| owner.is_active())
        }
        #[cfg(not(novarocks_dev_controls))]
        false
    }
    pub fn publish(&self, snapshot: QueryLifecycleConvergenceSnapshot) {
        #[cfg(any(test, feature = "test-support"))]
        self.publications.lock().unwrap().push(snapshot.clone());
        if !self.is_enabled() {
            return;
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(owner) = self.observer.get().and_then(std::sync::Weak::upgrade) {
            owner.publish(&snapshot);
        }
        #[cfg(any(test, feature = "test-support", novarocks_dev_controls))]
        {
            *self
                .latest
                .lock()
                .expect("coordinator lifecycle diagnostics lock") = Some(Box::new(snapshot));
        }
        #[cfg(not(any(test, feature = "test-support", novarocks_dev_controls)))]
        let _ = snapshot;
    }
}
impl QueryLifecycleConvergenceReader for CoordinatorLifecycleDiagnostics {
    fn latest_convergence_snapshot(&self) -> Option<QueryLifecycleConvergenceSnapshot> {
        #[cfg(any(test, feature = "test-support", novarocks_dev_controls))]
        {
            let mut latest = self
                .latest
                .lock()
                .expect("coordinator lifecycle diagnostics lock");
            if !self.is_enabled() {
                *latest = None;
                return None;
            }
            latest.as_deref().cloned()
        }
        #[cfg(not(any(test, feature = "test-support", novarocks_dev_controls)))]
        None
    }
}

impl novarocks_coordination::runtime::ports::Lifecycle for CoordinatorLifecycleDiagnostics {
    fn observes(&self, id: QueryExecutionId) -> bool {
        self.observes(id)
    }
    fn publish(&self, snapshot: QueryLifecycleConvergenceSnapshot) {
        self.publish(snapshot)
    }
}

use novarocks_coordination_types::ClusterMemoryFailure;
pub fn cluster_memory_label(reason: ClusterMemoryFailure) -> &'static str {
    match reason {
        ClusterMemoryFailure::UserLimit(_) => "user",
        ClusterMemoryFailure::TotalLimit(_) => "total",
        ClusterMemoryFailure::Pressure => "pressure",
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CoordinatorLifecycleDiagnostics, QueryLifecycleConvergenceReader,
        QueryLifecycleConvergenceSnapshot, RuntimeFilterTerminalRollupSnapshot,
        RuntimeFilterTerminalRollupUnavailable,
    };
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};

    #[test]
    fn retains_the_latest_frozen_attempt_without_execution_authority() {
        let diagnostics = CoordinatorLifecycleDiagnostics::default();
        diagnostics.observe_every_execution();
        let first =
            QueryExecutionId::new(QueryId::new(41, 42), AttemptId::new(1).expect("attempt"))
                .expect("execution id");
        let second =
            QueryExecutionId::new(QueryId::new(41, 43), AttemptId::new(1).expect("attempt"))
                .expect("execution id");

        assert!(
            QueryLifecycleConvergenceReader::latest_convergence_snapshot(&diagnostics).is_none()
        );
        for execution_id in [first, second] {
            diagnostics.publish(QueryLifecycleConvergenceSnapshot {
                execution_id,
                primary_error: None,
                failure: None,
                worker_node_executions_converged: false,
                runtime_filter: RuntimeFilterTerminalRollupSnapshot::Unavailable(
                    RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
                ),
            });
        }

        assert_eq!(
            QueryLifecycleConvergenceReader::latest_convergence_snapshot(&diagnostics)
                .expect("latest diagnostic")
                .execution_id,
            second
        );
    }
}
