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

//! Composite task protocol identities and their exact-match classification.

use std::fmt;

use crate::{QueryExecutionId, StageId, TaskId};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use uuid::Uuid;

/// Identity of one protocol operation.
///
/// A sender resolving an unknown transport outcome must replay its original
/// immutable request and retain this identity for receipt correlation.
/// Receiver replay decisions follow each entity and domain contract.
/// This identity alone promises no request-content check or result cache.
/// Observation RPCs without a wire operation id use a local correlation id.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct TaskOperationId(Uuid);

/// Transport-neutral validation failure for an operation identity.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TaskOperationIdError {
    Nil,
    NotUuidV7,
}

impl fmt::Display for TaskOperationIdError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Nil => "task operation id must not be nil",
            Self::NotUuidV7 => "task operation id must be UUIDv7",
        })
    }
}

impl std::error::Error for TaskOperationIdError {}

impl TaskOperationId {
    pub fn try_from_uuid(value: Uuid) -> Result<Self, TaskOperationIdError> {
        if value.is_nil() {
            return Err(TaskOperationIdError::Nil);
        }
        if value.get_version_num() != 7 {
            return Err(TaskOperationIdError::NotUuidV7);
        }
        Ok(Self(value))
    }

    pub fn try_from_bytes(value: [u8; 16]) -> Result<Self, TaskOperationIdError> {
        Self::try_from_uuid(Uuid::from_bytes(value))
    }

    pub const fn to_bytes(self) -> [u8; 16] {
        self.0.into_bytes()
    }

    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl fmt::Display for TaskOperationId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// Which identity component failed an exact match.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum IdentityField {
    QueryExecution,
    Stage,
    Task,
    BackendProcess,
    CoordinatorProcess,
}

impl IdentityField {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::QueryExecution => "query execution id",
            Self::Stage => "stage id",
            Self::Task => "task id",
            Self::BackendProcess => "backend process id",
            Self::CoordinatorProcess => "coordinator process id",
        }
    }
}

impl fmt::Display for IdentityField {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A fatal identity mismatch.
///
/// Every component of a task identity or query context reference is compared
/// exactly. A mismatch is always a fatal protocol error: an operation is never
/// retargeted at a different task, stage, or process.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct IdentityMismatch {
    field: IdentityField,
}

impl IdentityMismatch {
    pub const fn new(field: IdentityField) -> Self {
        Self { field }
    }

    pub const fn field(self) -> IdentityField {
        self.field
    }
}

impl fmt::Display for IdentityMismatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{} mismatch", self.field)
    }
}

impl std::error::Error for IdentityMismatch {}

/// The logical stage a task belongs to.
///
/// Stage state is a coordinator-derived aggregate observation over a stage's
/// complete, frozen task set. It is never a wire authority, so this reference
/// exists only to group tasks inside one query execution.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct StageRef {
    query_execution_id: QueryExecutionId,
    stage_id: StageId,
}

impl StageRef {
    pub const fn new(query_execution_id: QueryExecutionId, stage_id: StageId) -> Self {
        Self {
            query_execution_id,
            stage_id,
        }
    }

    pub const fn query_execution_id(self) -> QueryExecutionId {
        self.query_execution_id
    }

    pub const fn stage_id(self) -> StageId {
        self.stage_id
    }
}

impl fmt::Display for StageRef {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}/stage-{}",
            self.query_execution_id.query_id(),
            self.stage_id
        )
    }
}

/// The indivisible wire identity of one task.
///
/// Exactly this tuple addresses every task update, status, final info, and
/// termination request. `WorkerProcessId` is part of the identity, so a
/// restarted backend that reuses an endpoint can never accept or impersonate a
/// request minted for its predecessor.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct TaskIdentity {
    query_execution_id: QueryExecutionId,
    stage_id: StageId,
    task_id: TaskId,
    worker_process_id: WorkerProcessId,
}

impl TaskIdentity {
    pub const fn new(
        query_execution_id: QueryExecutionId,
        stage_id: StageId,
        task_id: TaskId,
        worker_process_id: WorkerProcessId,
    ) -> Self {
        Self {
            query_execution_id,
            stage_id,
            task_id,
            worker_process_id,
        }
    }

    pub const fn query_execution_id(self) -> QueryExecutionId {
        self.query_execution_id
    }

    pub const fn stage_id(self) -> StageId {
        self.stage_id
    }

    pub const fn task_id(self) -> TaskId {
        self.task_id
    }

    pub const fn worker_process_id(self) -> WorkerProcessId {
        self.worker_process_id
    }

    /// Only for local consumers that have already selected the query.
    pub const fn task_key(self) -> novarocks_cluster_types::UniqueId {
        self.query_execution_id
            .task_key(self.stage_id, self.task_id)
    }

    pub const fn stage_ref(self) -> StageRef {
        StageRef::new(self.query_execution_id, self.stage_id)
    }

    /// Compares two task identities component by component.
    ///
    /// The first differing component is reported so that callers can classify
    /// a process replacement separately from a wrong task inside the same
    /// process.
    pub fn verify_matches(self, other: Self) -> Result<(), IdentityMismatch> {
        if self.query_execution_id != other.query_execution_id {
            return Err(IdentityMismatch::new(IdentityField::QueryExecution));
        }
        if self.stage_id != other.stage_id {
            return Err(IdentityMismatch::new(IdentityField::Stage));
        }
        if self.task_id != other.task_id {
            return Err(IdentityMismatch::new(IdentityField::Task));
        }
        if self.worker_process_id != other.worker_process_id {
            return Err(IdentityMismatch::new(IdentityField::BackendProcess));
        }
        Ok(())
    }

    /// Verifies that a create request's query context reference addresses the
    /// same query execution and the same backend process as this task.
    ///
    /// The coordinator process id is deliberately not part of a task identity, so
    /// it is not compared here: a query context reference carries it, and the
    /// backend fences it against the context it owns.
    pub fn verify_node_execution(
        self,
        node_execution: NodeExecutionRef,
    ) -> Result<(), IdentityMismatch> {
        if self.query_execution_id != node_execution.query_execution_id() {
            return Err(IdentityMismatch::new(IdentityField::QueryExecution));
        }
        if self.worker_process_id != node_execution.worker_process_id() {
            return Err(IdentityMismatch::new(IdentityField::BackendProcess));
        }
        Ok(())
    }
}

impl fmt::Display for TaskIdentity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}/stage-{}/task-{}@{}",
            self.query_execution_id.query_id(),
            self.stage_id,
            self.task_id,
            self.worker_process_id
        )
    }
}

// Design: ADR-0352 (docs/adr/ADR-0352-name-node-execution-connector-bindings-and-operators.md)
/// Identity of one query execution's shared protocol state on a Worker process.
/// Tasks across stages can share this reference. A creation header can arrive
/// before the first Task, and an abort can precede creation.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct NodeExecutionRef {
    query_execution_id: QueryExecutionId,
    coordinator_process_id: CoordinatorProcessId,
    worker_process_id: WorkerProcessId,
}

impl NodeExecutionRef {
    pub const fn new(
        query_execution_id: QueryExecutionId,
        coordinator_process_id: CoordinatorProcessId,
        worker_process_id: WorkerProcessId,
    ) -> Self {
        Self {
            query_execution_id,
            coordinator_process_id,
            worker_process_id,
        }
    }

    pub const fn query_execution_id(self) -> QueryExecutionId {
        self.query_execution_id
    }

    pub const fn coordinator_process_id(self) -> CoordinatorProcessId {
        self.coordinator_process_id
    }

    pub const fn worker_process_id(self) -> WorkerProcessId {
        self.worker_process_id
    }

    /// Compares two context references component by component.
    pub fn verify_matches(self, other: Self) -> Result<(), IdentityMismatch> {
        if self.query_execution_id != other.query_execution_id {
            return Err(IdentityMismatch::new(IdentityField::QueryExecution));
        }
        if self.coordinator_process_id != other.coordinator_process_id {
            return Err(IdentityMismatch::new(IdentityField::CoordinatorProcess));
        }
        if self.worker_process_id != other.worker_process_id {
            return Err(IdentityMismatch::new(IdentityField::BackendProcess));
        }
        Ok(())
    }
}

impl fmt::Display for NodeExecutionRef {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{}@fe-{}/be-{}",
            self.query_execution_id.query_id(),
            self.coordinator_process_id,
            self.worker_process_id
        )
    }
}

#[cfg(test)]
mod tests {
    use super::{
        IdentityField, IdentityMismatch, NodeExecutionRef, TaskIdentity, TaskOperationId,
        TaskOperationIdError,
    };
    use crate::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_cluster_types::WorkerProcessId;
    use uuid::Uuid;

    fn execution(attempt: u64) -> QueryExecutionId {
        QueryExecutionId::new(
            QueryId::new(7, 9),
            AttemptId::new(attempt).expect("nonzero attempt"),
        )
        .expect("nonzero query id")
    }

    fn identity(
        execution_id: QueryExecutionId,
        stage: u32,
        task: u32,
        backend: WorkerProcessId,
    ) -> TaskIdentity {
        TaskIdentity::new(
            execution_id,
            StageId::new(stage).expect("nonzero stage"),
            TaskId::new(task).expect("nonzero task"),
            backend,
        )
    }

    #[test]
    fn operation_id_is_exact_uuid_v7_and_non_nil() {
        let id = crate::testkit::task_operation_id();
        assert_eq!(TaskOperationId::try_from_bytes(id.to_bytes()), Ok(id));
        assert_eq!(
            TaskOperationId::try_from_uuid(Uuid::nil()),
            Err(TaskOperationIdError::Nil)
        );
        assert_eq!(
            TaskOperationId::try_from_uuid(Uuid::new_v4()),
            Err(TaskOperationIdError::NotUuidV7)
        );
    }

    #[test]
    fn task_identity_reports_the_first_mismatching_component() {
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let base = identity(execution(1), 2, 3, backend);

        assert_eq!(base.verify_matches(base), Ok(()));
        assert_eq!(
            base.verify_matches(identity(execution(2), 2, 3, backend)),
            Err(IdentityMismatch::new(IdentityField::QueryExecution))
        );
        assert_eq!(
            base.verify_matches(identity(execution(1), 4, 3, backend)),
            Err(IdentityMismatch::new(IdentityField::Stage))
        );
        assert_eq!(
            base.verify_matches(identity(execution(1), 2, 5, backend)),
            Err(IdentityMismatch::new(IdentityField::Task))
        );
        assert_eq!(
            base.verify_matches(identity(
                execution(1),
                2,
                3,
                novarocks_cluster_types::testkit::worker_process_id()
            )),
            Err(IdentityMismatch::new(IdentityField::BackendProcess))
        );
    }

    #[test]
    fn create_requires_a_node_execution_ref_matching_query_and_backend_exactly() {
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let task = identity(execution(1), 2, 3, backend);
        let node_execution = NodeExecutionRef::new(execution(1), coordinator, backend);

        assert_eq!(task.verify_node_execution(node_execution), Ok(()));
        assert_eq!(
            task.verify_node_execution(NodeExecutionRef::new(execution(2), coordinator, backend)),
            Err(IdentityMismatch::new(IdentityField::QueryExecution))
        );
        assert_eq!(
            task.verify_node_execution(NodeExecutionRef::new(
                execution(1),
                coordinator,
                novarocks_cluster_types::testkit::worker_process_id()
            )),
            Err(IdentityMismatch::new(IdentityField::BackendProcess))
        );
        // A different coordinator incarnation is fenced by the context owner, not
        // by the task identity: the task tuple never carries it.
        assert_eq!(
            task.verify_node_execution(NodeExecutionRef::new(
                execution(1),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                backend
            )),
            Ok(())
        );
    }

    #[test]
    fn node_execution_ref_fences_the_coordinator_incarnation() {
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let base = NodeExecutionRef::new(execution(1), coordinator, backend);

        assert_eq!(base.verify_matches(base), Ok(()));
        assert_eq!(
            base.verify_matches(NodeExecutionRef::new(
                execution(1),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                backend
            )),
            Err(IdentityMismatch::new(IdentityField::CoordinatorProcess))
        );
    }

    #[test]
    fn identities_render_every_component() {
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let task = identity(execution(1), 2, 3, backend);
        let rendered = task.to_string();
        assert!(rendered.contains("stage-2"), "{rendered}");
        assert!(rendered.contains("task-3"), "{rendered}");
        assert!(rendered.contains(&backend.to_string()), "{rendered}");
        assert_eq!(task.stage_ref().stage_id().get(), 2);
    }
}
