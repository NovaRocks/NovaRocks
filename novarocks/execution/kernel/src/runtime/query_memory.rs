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
//! Carries the original query's memory context and allocation observation.
use super::execution_runtime::ExecutionRuntime;
use super::task::{ExecutionFailure, ExecutionResult};
use super::task_measurements::OperatorInstanceMeasurement;
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::TaskIdentity;

use novarocks_memory::{
    CapacityError, ExternalRef, LocalMemoryManager, MemoryConsumer, MemoryTrackingContext,
    lane::CoverageError,
};
use std::sync::{Arc, OnceLock};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryMemoryBindingError {
    OwnerAttemptMismatch,
    TaskAttemptMismatch,
    MissingTaskIdentity,
    QueryIdentityMismatch,
    MissingExecutionRuntime,
    Authority(CapacityError),
}
impl std::fmt::Display for QueryMemoryBindingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OwnerAttemptMismatch => f.write_str("query memory owner attempt mismatch"),
            Self::TaskAttemptMismatch => f.write_str("query memory task attempt mismatch"),
            Self::MissingTaskIdentity => f.write_str("query memory binding requires task identity"),
            Self::QueryIdentityMismatch => {
                f.write_str("query memory invocation query identity mismatch")
            }
            Self::MissingExecutionRuntime => {
                f.write_str("query memory binding requires execution runtime")
            }
            Self::Authority(error) => error.fmt(f),
        }
    }
}
impl std::error::Error for QueryMemoryBindingError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Authority(cause) => Some(cause),
            _ => None,
        }
    }
}

// Design: ADR-0278 (docs/adr/ADR-0278-query-memory-follows-original-execution-ownership.md)
/// Supplied by the exact context owner. Clones reference the original context.
#[derive(Clone)]
pub struct QueryMemoryBinding {
    execution: QueryExecutionId,
    context: MemoryTrackingContext,
    operator: Option<Arc<OperatorMemoryContext>>,
    observation: novarocks_memory::lane::LaneShards,
}

/// One instance owns at most one independent context. The measurement keeps
/// only passive observations, so a final snapshot cannot extend its lifetime.
pub struct OperatorMemoryContext {
    task: MemoryTrackingContext,
    role: &'static str,
    context: OnceLock<Result<MemoryTrackingContext, CoverageError>>,
    measurement: Option<Arc<OperatorInstanceMeasurement>>,
}

impl OperatorMemoryContext {
    pub(crate) fn new(
        task: MemoryTrackingContext,
        role: &'static str,
        measurement: Option<Arc<OperatorInstanceMeasurement>>,
    ) -> Arc<Self> {
        if let Some(row) = &measurement {
            row.register_memory();
        }
        Arc::new(Self {
            task,
            role,
            context: OnceLock::new(),
            measurement,
        })
    }

    pub fn context(&self) -> Result<&MemoryTrackingContext, CoverageError> {
        self.context
            .get_or_init(|| {
                let context = self.task.open_child(self.role)?;
                if let Some(row) = &self.measurement {
                    row.observe_memory(context.observe());
                }
                Ok(context)
            })
            .as_ref()
            .map_err(|error| *error)
    }

    /// The measured instance this context belongs to.
    pub(crate) fn measurement(&self) -> Option<&Arc<OperatorInstanceMeasurement>> {
        self.measurement.as_ref()
    }

    pub(crate) fn peak_bytes(&self) -> Option<u64> {
        match self.context.get() {
            None => Some(0),
            Some(Ok(context)) => Some(context.peak_bytes()),
            Some(Err(_)) => None,
        }
    }
}

impl QueryMemoryBinding {
    pub(crate) fn open_stage_context(
        &self,
        role: &'static str,
    ) -> ExecutionResult<MemoryTrackingContext> {
        self.context.open_child(role).map_err(|cause| {
            ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause))
        })
    }

    pub(crate) fn for_operator(
        mut self,
        role: &'static str,
        measurement: Option<Arc<OperatorInstanceMeasurement>>,
    ) -> Self {
        self.operator = Some(OperatorMemoryContext::new(
            self.context.clone(),
            role,
            measurement,
        ));
        self
    }

    pub fn operator_memory_context(&self) -> Option<&Arc<OperatorMemoryContext>> {
        self.operator.as_ref()
    }

    pub fn for_worker_context(
        execution: QueryExecutionId,
        manager: &LocalMemoryManager,
        context: MemoryTrackingContext,
    ) -> Result<Self, QueryMemoryBindingError> {
        let id = execution.query_id();
        if context.query().id() != ExternalRef::new(id.high() as u64, id.low() as u64) {
            return Err(QueryMemoryBindingError::QueryIdentityMismatch);
        }
        if !manager
            .pool()
            .is_some_and(|pool| std::ptr::eq(pool, context.query().pool()))
        {
            return Err(QueryMemoryBindingError::Authority(CapacityError::Invalid {
                detail: "query scope belongs to a different memory pool",
            }));
        }
        Ok(Self {
            execution,
            operator: None,
            context,
            observation: manager.create_service_observation(),
        })
    }

    pub fn for_task(mut self, stage: u32) -> Result<Self, CoverageError> {
        self.operator = None;
        self.context = self.context.open_peer(MemoryConsumer::Stage(stage))?;
        Ok(self)
    }

    pub fn memory_context(&self) -> &MemoryTrackingContext {
        &self.context
    }

    pub fn check_live_limit(&self) -> ExecutionResult<()> {
        self.context
            .check_limit()
            .map_err(|cause| ExecutionFailure::task_memory_limit(&self.context, cause))
    }

    pub const fn execution(&self) -> QueryExecutionId {
        self.execution
    }
    /// Bind the original Task memory for a synchronous execution step.
    pub fn run_attributed<T>(&self, run: impl FnOnce() -> T) -> ExecutionResult<T> {
        self.context.run(run).map_err(|cause| {
            ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause))
        })
    }

    pub(crate) fn run_attributed_with_boundaries<T>(
        &self,
        run: impl FnOnce(&mut novarocks_memory::MemoryContextGuard<'_>) -> T,
    ) -> ExecutionResult<T> {
        self.context.run_with_boundaries(run).map_err(|cause| {
            ExecutionFailure::from_domain(novarocks_memory_failure::CoverageFailure(cause))
        })
    }

    /// Check the original memory limit at a publication boundary.
    pub fn check_publication(&self) -> ExecutionResult<()> {
        self.check_live_limit()
    }

    /// Allocation observation for this owner. An uncovered handle still
    /// shadows the ambient owner and never grants memory or execution rights.
    pub fn observation(&self) -> &novarocks_memory::lane::LaneShards {
        &self.observation
    }
    pub fn validate_task_runtime(
        &self,
        identity: TaskIdentity,
        runtime: &ExecutionRuntime,
    ) -> Result<(), QueryMemoryBindingError> {
        if identity.query_execution_id() != self.execution {
            return Err(QueryMemoryBindingError::TaskAttemptMismatch);
        }
        if !runtime.node_memory().owns_pool(self.context.query().pool()) {
            return Err(QueryMemoryBindingError::Authority(CapacityError::Invalid {
                detail: "query scope belongs to a different runtime memory pool",
            }));
        }
        Ok(())
    }
}

#[cfg(any(test, novarocks_dev_controls))]
pub(crate) fn test_query_memory_binding(
    execution: QueryExecutionId,
    manager: Arc<LocalMemoryManager>,
) -> QueryMemoryBinding {
    let id = execution.query_id();
    let query = manager
        .open_query(ExternalRef::new(id.high() as u64, id.low() as u64), None)
        .unwrap();
    let context = query
        .open_memory_context(
            &Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    QueryMemoryBinding::for_worker_context(execution, &manager, context).unwrap()
}

#[cfg(test)]
pub(crate) fn limited_test_binding() -> QueryMemoryBinding {
    use novarocks_execution_types::{AttemptId, QueryId};
    let manager = LocalMemoryManager::for_worker(64 << 20, 0, 64 << 10).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 2), None).unwrap();
    let execution = QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap();
    let context = query
        .open_memory_context(
            &Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    QueryMemoryBinding::for_worker_context(execution, &manager, context).unwrap()
}

#[cfg(test)]
pub(crate) fn exceed_test_limit(binding: &QueryMemoryBinding) -> ExecutionFailure {
    use std::alloc::{GlobalAlloc, Layout, System};
    let allocator = novarocks_memory::attribution::AttributingAllocator::new(System);
    let layout = Layout::from_size_align(128 << 10, 8).unwrap();
    // SAFETY: return the single nonzero allocation to its original allocator below.
    let block = binding
        .run_attributed(|| unsafe { allocator.alloc(layout) })
        .unwrap();
    assert!(!block.is_null());
    let error = binding.check_live_limit().unwrap_err();
    unsafe { allocator.dealloc(block, layout) };
    error
}

#[cfg(test)]
pub(crate) fn test_task_memory_context(limit: u64) -> MemoryTrackingContext {
    let manager = LocalMemoryManager::for_worker(128 * 1024 * 1024, 0, limit).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    query
        .open_memory_context(
            &Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap()
}

#[cfg(test)]
mod tests;

impl novarocks_failure_types::FailureProjection for QueryMemoryBindingError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        use novarocks_failure_types::{FailureClass, FailureFact};
        let reason = match self {
            Self::OwnerAttemptMismatch => ExecutionReason::QueryMemoryOwnerAttempt,
            Self::TaskAttemptMismatch => ExecutionReason::QueryMemoryTaskAttempt,
            Self::MissingTaskIdentity => ExecutionReason::QueryMemoryMissingTask,
            Self::QueryIdentityMismatch => ExecutionReason::QueryMemoryQueryIdentity,
            Self::MissingExecutionRuntime => ExecutionReason::QueryMemoryMissingRuntime,
            Self::Authority(cause) => {
                return novarocks_memory_failure::CapacityFailureProjection::new(cause)
                    .failure_fact();
            }
        };
        FailureFact::new(FailureClass::Invariant, reason.reason())
    }
}
impl From<QueryMemoryBindingError> for crate::runtime::task::ExecutionFailure {
    fn from(cause: QueryMemoryBindingError) -> Self {
        Self::from_domain(cause)
    }
}
