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

//! Process-supplied resource construction and exact NodeExecution references.
//! This object owns no query directory, independent query lifetime, expiry
//! service, registration counter, or task-key route.

use novarocks_execution::runtime::{
    node_execution_resources::{NodeExecutionResources, NodeExecutionTaskGuard},
    profile::Profiler,
    query_memory::{QueryMemoryBinding, QueryMemoryBindingError},
    query_options::QueryOptions,
    task::{
        LocalTaskPrepareContext,
        io::{ExchangeFrameTransmitter, TaskEventSink, TaskResultWriter},
    },
};
use novarocks_execution::runtime_filter::RuntimeFilterSessionRef;
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::TaskIdentity;
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer, QueryMemoryError,
    lane::CoverageError,
};
use std::sync::Arc;

#[derive(Clone)]
pub struct RpcQueryContextRuntime {
    manager: Arc<LocalMemoryManager>,
    #[cfg(novarocks_dev_controls)]
    test_controls: Option<Arc<crate::test_controls::RpcTestControls>>,
    #[cfg(novarocks_dev_controls)]
    observation_controls: Option<Arc<crate::test_observation_controls::WorkerObservationControls>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct QueryMemoryRequest {
    query_memory_limit_per_node_bytes: Option<i64>,
}

impl From<&QueryOptions> for QueryMemoryRequest {
    fn from(options: &QueryOptions) -> Self {
        Self {
            query_memory_limit_per_node_bytes: options.query_memory_limit_per_node_bytes,
        }
    }
}

#[cfg(test)]
impl From<Option<i64>> for QueryMemoryRequest {
    fn from(query_memory_limit_per_node_bytes: Option<i64>) -> Self {
        Self {
            query_memory_limit_per_node_bytes,
        }
    }
}

impl RpcQueryContextRuntime {
    pub(crate) fn new(manager: Arc<LocalMemoryManager>) -> Self {
        Self {
            manager,
            #[cfg(novarocks_dev_controls)]
            test_controls: None,
            #[cfg(novarocks_dev_controls)]
            observation_controls: None,
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_test_controls(
        mut self,
        controls: Option<Arc<crate::test_controls::RpcTestControls>>,
    ) -> Self {
        self.test_controls = controls;
        self
    }
    #[cfg(novarocks_dev_controls)]
    pub fn test_controls(&self) -> Option<Arc<crate::test_controls::RpcTestControls>> {
        self.test_controls.clone()
    }
    #[cfg(novarocks_dev_controls)]
    pub fn with_observation_controls(
        mut self,
        controls: Option<Arc<crate::test_observation_controls::WorkerObservationControls>>,
    ) -> Self {
        self.observation_controls = controls;
        self
    }
    #[cfg(novarocks_dev_controls)]
    pub fn observation_controls(
        &self,
    ) -> Option<Arc<crate::test_observation_controls::WorkerObservationControls>> {
        self.observation_controls.clone()
    }

    #[cfg(test)]
    pub(crate) fn establish_query_resources(
        &self,
        execution: QueryExecutionId,
        request: impl Into<QueryMemoryRequest>,
    ) -> Result<Arc<NodeExecutionResources>, RpcTaskAdmissionError> {
        self.establish_node_execution_query_resources(
            execution,
            request.into(),
            &Arc::new(AttemptMemoryLimit::new()),
        )
    }

    pub(crate) fn establish_node_execution_query_resources(
        &self,
        execution: QueryExecutionId,
        request: QueryMemoryRequest,
        attempt: &Arc<AttemptMemoryLimit>,
    ) -> Result<Arc<NodeExecutionResources>, RpcTaskAdmissionError> {
        let requested = request
            .query_memory_limit_per_node_bytes
            .map(|raw| u64::try_from(raw).map_err(|_| RpcTaskAdmissionError::InvalidLimit(raw)))
            .transpose()?;
        let id = execution.query_id();
        let query = self
            .manager
            .open_query(
                ExternalRef::new(id.high() as u64, id.low() as u64),
                requested,
            )
            .map_err(RpcTaskAdmissionError::Pool)?;
        let filter = query
            .open_memory_context(attempt, MemoryConsumer::Named("RuntimeFilter"))
            .map_err(RpcTaskAdmissionError::Record)?;
        let memory = QueryMemoryBinding::for_worker_context(execution, &self.manager, filter)
            .map_err(RpcTaskAdmissionError::Binding)?;
        NodeExecutionResources::try_new(execution, memory)
            .map(Arc::new)
            .map_err(RpcTaskAdmissionError::Binding)
    }

    fn validate_limit(
        &self,
        context: &NodeExecutionResources,
        request: QueryMemoryRequest,
    ) -> Result<(), RpcTaskAdmissionError> {
        let requested = request
            .query_memory_limit_per_node_bytes
            .map(|raw| u64::try_from(raw).map_err(|_| RpcTaskAdmissionError::InvalidLimit(raw)))
            .transpose()?;
        let scope = context.memory_binding().memory_context();
        if !self
            .manager
            .pool()
            .is_some_and(|pool| std::ptr::eq(pool, scope.query().pool()))
        {
            return Err(RpcTaskAdmissionError::ForeignMemoryPool);
        }
        if self.manager.effective_query_limit(requested) != Some(scope.query().limit_bytes()) {
            return Err(RpcTaskAdmissionError::QueryMemoryLimitPerNodeMismatch);
        }
        Ok(())
    }

    pub(crate) fn prepare_task_memory(
        &self,
        context: &Arc<NodeExecutionResources>,
        identity: TaskIdentity,
        request: impl Into<QueryMemoryRequest>,
    ) -> Result<RpcQueryPreparationMemory, RpcTaskAdmissionError> {
        if identity.query_execution_id() != context.execution() {
            return Err(RpcTaskAdmissionError::Binding(
                QueryMemoryBindingError::TaskAttemptMismatch,
            ));
        }
        self.validate_limit(context, request.into())?;
        let (query_memory, query_task) = context
            .prepare_task_memory(identity.stage_id().get())
            .map_err(RpcTaskAdmissionError::Record)?;
        Ok(RpcQueryPreparationMemory {
            query_memory,
            query_task,
        })
    }

    #[cfg(test)]
    /// A reference supplied by the original instance, never a key-only lookup
    /// and never a task-side context creation or replacement.
    pub(crate) fn prepare_query_memory_typed(
        &self,
        context: &Arc<NodeExecutionResources>,
        request: impl Into<QueryMemoryRequest>,
    ) -> Result<RpcQueryPreparationMemory, RpcTaskAdmissionError> {
        self.validate_limit(context, request.into())?;
        Ok(RpcQueryPreparationMemory {
            query_memory: context.memory_binding().clone(),
            query_task: context.task_guard(),
        })
    }
    pub(crate) fn validate_type_construction(
        &self,
        context: &NodeExecutionResources,
        request: impl Into<QueryMemoryRequest>,
    ) -> Result<(), RpcTaskAdmissionError> {
        self.validate_limit(context, request.into())
    }
    pub(crate) fn prepare_admission_with_memory(
        &self,

        memory: RpcQueryPreparationMemory,
        runtime_filter: Option<RuntimeFilterSessionRef>,
    ) -> RpcTaskAdmissionResources {
        let RpcQueryPreparationMemory {
            query_memory,
            query_task,
        } = memory;
        RpcTaskAdmissionResources {
            query_memory: Some(query_memory),
            query_task: Some(query_task),
            runtime_filter,
        }
    }
}

#[derive(Debug)]
pub(crate) enum RpcTaskAdmissionError {
    InvalidLimit(i64),
    QueryMemoryLimitPerNodeMismatch,
    ForeignMemoryPool,
    Binding(QueryMemoryBindingError),
    Pool(QueryMemoryError),
    Record(CoverageError),
}
impl std::fmt::Display for RpcTaskAdmissionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidLimit(limit) => {
                write!(f, "invalid query memory limit {limit}")
            }
            Self::QueryMemoryLimitPerNodeMismatch => f.write_str(
                "Task per-node query memory request differs from the original frozen request",
            ),
            Self::ForeignMemoryPool => {
                f.write_str("NodeExecution belongs to a different Worker memory pool")
            }
            Self::Binding(error) => error.fmt(f),
            Self::Pool(error) => error.fmt(f),
            Self::Record(error) => write!(f, "cannot open a worker memory record: {error:?}"),
        }
    }
}
impl std::error::Error for RpcTaskAdmissionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Binding(error) => Some(error),
            Self::Pool(error) => Some(error),
            Self::InvalidLimit(_)
            | Self::QueryMemoryLimitPerNodeMismatch
            | Self::ForeignMemoryPool
            | Self::Record(_) => None,
        }
    }
}
impl novarocks_execution_types::failure::FailureProjection for RpcTaskAdmissionError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        match self {
            Self::Binding(error) => error.failure_fact(),
            Self::Record(
                CoverageError::RecordStoreExhausted { .. }
                | CoverageError::RecordStorageUnavailable,
            ) => FailureFact::new(
                FailureClass::Resource,
                FailureReason::new(domain::RPC, std::num::NonZeroU16::new(834).unwrap()),
            ),
            Self::Pool(_) | Self::Record(_) | Self::ForeignMemoryPool => FailureFact::new(
                FailureClass::Invariant,
                FailureReason::new(domain::RPC, std::num::NonZeroU16::new(835).unwrap()),
            ),
            // RPC reasons 830, 831, and 833 are retired.
            Self::InvalidLimit(_) | Self::QueryMemoryLimitPerNodeMismatch => FailureFact::new(
                FailureClass::Invariant,
                FailureReason::new(domain::RPC, std::num::NonZeroU16::new(832).unwrap()),
            ),
        }
    }
}
pub(crate) struct RpcQueryPreparationMemory {
    query_memory: QueryMemoryBinding,
    query_task: NodeExecutionTaskGuard,
}
impl RpcQueryPreparationMemory {
    pub(crate) fn binding(&self) -> &QueryMemoryBinding {
        &self.query_memory
    }
}

pub struct RpcTaskAdmissionResources {
    query_memory: Option<QueryMemoryBinding>,
    query_task: Option<NodeExecutionTaskGuard>,
    runtime_filter: Option<RuntimeFilterSessionRef>,
}

impl RpcTaskAdmissionResources {
    pub fn query_memory(&self) -> Option<&QueryMemoryBinding> {
        self.query_memory.as_ref()
    }

    pub fn into_prepare_context(
        self,
        profiler: Option<Profiler>,
        exchange_transmitter: Arc<dyn ExchangeFrameTransmitter>,
        result_writer: Arc<dyn TaskResultWriter>,
        event_sink: Arc<dyn TaskEventSink>,
        identity: novarocks_execution_types::TaskIdentity,
        control: Arc<novarocks_execution::runtime::task_control::TaskExecutionControl>,
        completion: novarocks_execution_types::AdmittedWorkParts<
            novarocks_execution::runtime::task::ExecutionFailure,
        >,
    ) -> LocalTaskPrepareContext {
        let mut context = LocalTaskPrepareContext::new(
            profiler,
            self.runtime_filter,
            exchange_transmitter,
            result_writer,
            event_sink,
            identity,
            control,
            completion,
        )
        .with_query_memory(self.query_memory);
        if let Some(guard) = self.query_task {
            context = context.with_query_task_guard(guard);
        }
        context
    }
}

#[cfg(test)]
#[path = "rpc_query_memory_transport_tests.rs"]
mod memory_transport_tests;
