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

//! Typed task-protocol evidence produced from Worker-owned facts.
//!
//! A deployment decides whether and where this evidence is rendered.  The
//! Worker only classifies the settled receipt or lifecycle fact once, so an
//! adapter cannot accidentally reinterpret an idempotent replay as an apply.

use novarocks_execution_types::task_execution::identity::{NodeExecutionRef, TaskIdentity};

use novarocks_execution_types::task_execution::operation::OperationOutcome;
use novarocks_execution_types::task_execution::status::TaskState;
use novarocks_worker_decisions::node_execution::NodeExecutionAbortOrigin;

use crate::{CreateTaskOutcome, NodeExecutionOutcome};

/// The runtime-filter observation carried by an applied node execution release.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RuntimeFilterSealObservation {
    Absent,
    Available,
    Unavailable,
}

/// One accepted Worker fact for the independent development observation port.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NodeExecutionLifecycleEvent {
    pub node_execution: NodeExecutionRef,
    pub close_epoch: u64,
    pub fact: NodeExecutionLifecycleFact,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeExecutionLifecycleFact {
    LocalAbandoned,
    AbortConverged(NodeExecutionAbortOrigin),
}

/// One Worker-owned task-protocol fact for a process-local telemetry adapter.
#[derive(Clone, Debug, Eq, PartialEq)]
#[expect(
    clippy::large_enum_variant,
    reason = "one event at a time is handed by value to the telemetry adapter"
)]
pub enum TaskProtocolEvent {
    NodeExecutionCreationHeaderApplied {
        node_execution: NodeExecutionRef,
    },
    NodeExecutionCreationHeaderIdempotent {
        node_execution: NodeExecutionRef,
    },
    NodeExecutionCreationHeaderConflict {
        node_execution: NodeExecutionRef,
    },

    TaskCreateApplied {
        identity: TaskIdentity,
    },
    TaskCreateIdempotent {
        identity: TaskIdentity,
    },
    NodeExecutionReleaseApplied {
        node_execution: NodeExecutionRef,
    },
    RuntimeFiltersSealed {
        node_execution: NodeExecutionRef,
        runtime_filter: RuntimeFilterSealObservation,
    },
    #[cfg(novarocks_dev_controls)]
    TaskUsage {
        identity: TaskIdentity,
        source: &'static str,
        version: u64,
        counters: novarocks_execution_types::TaskExecutionCounters,
        /// Reported by a status. A stop carries no memory.
        user_memory: Option<u64>,
    },
    TaskTerminalRetained {
        identity: TaskIdentity,
        state: TaskState,
    },
    NodeExecutionAbortApplied {
        node_execution: NodeExecutionRef,
    },
}

impl TaskProtocolEvent {
    /// Maps an establish receipt to its observable domain progression.
    pub fn establish_node_execution(
        node_execution: NodeExecutionRef,
        receipt: &NodeExecutionOutcome,
    ) -> Option<Self> {
        match receipt.outcome() {
            OperationOutcome::Accepted => {
                Some(Self::NodeExecutionCreationHeaderApplied { node_execution })
            }
            OperationOutcome::Idempotent => {
                Some(Self::NodeExecutionCreationHeaderIdempotent { node_execution })
            }
            OperationOutcome::NodeExecutionConflict => {
                Some(Self::NodeExecutionCreationHeaderConflict { node_execution })
            }
            _ => None,
        }
    }

    /// Maps a create receipt to its observable domain progression.
    ///
    /// A create replay is decided by the task identity it names, so there is
    /// no third progression: a replay is idempotent whatever body it carried,
    /// and every refusal is the refusal it names rather than a comparison.
    pub fn create_task(identity: TaskIdentity, receipt: &CreateTaskOutcome) -> Option<Self> {
        match receipt.outcome() {
            OperationOutcome::Accepted => Some(Self::TaskCreateApplied { identity }),
            OperationOutcome::Idempotent => Some(Self::TaskCreateIdempotent { identity }),
            _ => None,
        }
    }

    /// Records the one release that actually moved an active node execution to release.
    pub fn release_node_execution(
        node_execution: NodeExecutionRef,
        receipt: &NodeExecutionOutcome,
    ) -> Option<Self> {
        (receipt.outcome() == OperationOutcome::Accepted
            && receipt.acknowledgement().is_some_and(|ack| {
                ack.state() == novarocks_execution_types::NodeExecutionState::Releasing
            }))
        .then_some(Self::NodeExecutionReleaseApplied { node_execution })
    }

    pub const fn task_terminal_retained(identity: TaskIdentity, state: TaskState) -> Self {
        Self::TaskTerminalRetained { identity, state }
    }

    /// Maps an abort receipt to the one operation that delivered cancellation.
    pub fn abort_node_execution(
        node_execution: NodeExecutionRef,
        receipt: &NodeExecutionOutcome,
    ) -> Option<Self> {
        (receipt.outcome() == OperationOutcome::Accepted)
            .then_some(Self::NodeExecutionAbortApplied { node_execution })
    }
}

#[cfg(test)]
mod tests {
    use super::TaskProtocolEvent;
    use crate::{CreateTaskOutcome, NodeExecutionOutcome, OperationReceipt};
    use novarocks_execution_types::task_execution::identity::{NodeExecutionRef, TaskIdentity};
    use novarocks_execution_types::task_execution::operation::OperationOutcome;
    use novarocks_execution_types::task_execution::transition::NodeExecutionState;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};

    fn node_execution() -> NodeExecutionRef {
        NodeExecutionRef::new(
            QueryExecutionId::new(
                QueryId::new(7, 11),
                AttemptId::new(1).expect("attempt is nonzero"),
            )
            .expect("query id is nonzero"),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        )
    }

    fn task(node_execution: NodeExecutionRef) -> TaskIdentity {
        TaskIdentity::new(
            node_execution.query_execution_id(),
            StageId::new(1).expect("stage is nonzero"),
            TaskId::new(1).expect("task is nonzero"),
            node_execution.worker_process_id(),
        )
    }

    #[test]
    fn only_domain_progressions_become_events() {
        let node_execution = node_execution();
        let establish: NodeExecutionOutcome = OperationReceipt::rejected(
            novarocks_execution_types::testkit::task_operation_id(),
            OperationOutcome::NodeExecutionConflict,
            "test",
        );
        assert!(matches!(
            TaskProtocolEvent::establish_node_execution(node_execution, &establish),
            Some(TaskProtocolEvent::NodeExecutionCreationHeaderConflict { node_execution: actual }) if actual == node_execution
        ));

        let create: CreateTaskOutcome = OperationReceipt::rejected(
            novarocks_execution_types::testkit::task_operation_id(),
            OperationOutcome::Idempotent,
            "test",
        );
        assert!(matches!(
            TaskProtocolEvent::create_task(task(node_execution), &create),
            Some(TaskProtocolEvent::TaskCreateIdempotent { .. })
        ));

        let rejected: NodeExecutionOutcome = OperationReceipt::rejected(
            novarocks_execution_types::testkit::task_operation_id(),
            OperationOutcome::InvalidStateOrRequest,
            "test",
        );
        assert_eq!(
            TaskProtocolEvent::abort_node_execution(node_execution, &rejected),
            None
        );
    }

    #[test]
    fn release_event_requires_a_real_release() {
        let node_execution = node_execution();
        let receipt: NodeExecutionOutcome = OperationReceipt::acknowledged(
            novarocks_execution_types::testkit::task_operation_id(),
            OperationOutcome::Accepted,
            novarocks_execution_types::NodeExecutionReceipt::new(
                node_execution,
                NodeExecutionState::Releasing,
            ),
        );
        assert!(matches!(
            TaskProtocolEvent::release_node_execution(node_execution, &receipt,),
            Some(TaskProtocolEvent::NodeExecutionReleaseApplied { .. })
        ));
    }
}
