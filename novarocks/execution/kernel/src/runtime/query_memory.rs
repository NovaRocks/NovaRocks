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
//! Carries the original query's memory scope and allocation observation.
use super::execution_runtime::ExecutionRuntime;
use super::task::{ExecutionFailure, ExecutionResult};
use novarocks_execution_contract::TaskIdentity;
#[cfg(test)]
use novarocks_memory::MemoryAuthority;
use novarocks_memory::{
    Account, CapacityError, ExternalRef, LocalMemoryManager, MemoryConsumer, MemoryScope,
    lane::CoverageError,
};
use novarocks_memory_failure::WorkPublicationFailure;
use novarocks_types::identity::QueryExecutionId;
#[cfg(test)]
use std::sync::Arc;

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
/// Supplied by the exact context owner. Clones reference the original scope.
#[derive(Clone)]
pub struct QueryMemoryBinding {
    execution: QueryExecutionId,
    owner: QueryMemoryOwner,
    observation: novarocks_memory::lane::LaneShards,
}

#[derive(Clone)]
enum QueryMemoryOwner {
    Worker(MemoryScope),
    #[cfg(test)]
    Fixture {
        authority: Arc<MemoryAuthority>,
        account: Account,
    },
}

impl QueryMemoryBinding {
    #[cfg(test)]
    pub fn try_new(
        execution: QueryExecutionId,
        authority: Arc<MemoryAuthority>,
        account: Account,
    ) -> Result<Self, QueryMemoryBindingError> {
        authority
            .validate_account(&account)
            .map_err(QueryMemoryBindingError::Authority)?;
        let observation = account.create_lane_shards();
        if account.work_limit_bytes().is_some() {
            use novarocks_memory::lane::CoverageGap;
            observation.coverage().map_err(|gap| {
                QueryMemoryBindingError::Authority(match gap {
                    CoverageGap::ObservationExhausted => CapacityError::MetadataExhausted {
                        registry: novarocks_memory::MetadataRegistryLabel::ObservationRecords,
                        limit: u64::from(authority.observation_record_capacity()),
                    },
                    CoverageGap::AccountClosed => CapacityError::Closed {
                        account: account.id(),
                    },
                })
            })?;
        }
        Ok(Self {
            execution,
            owner: QueryMemoryOwner::Fixture { authority, account },
            observation,
        })
    }

    pub fn for_worker_scope(
        execution: QueryExecutionId,
        manager: &LocalMemoryManager,
        scope: MemoryScope,
    ) -> Result<Self, QueryMemoryBindingError> {
        let id = execution.query_id();
        if scope.query().id() != ExternalRef::new(id.high() as u64, id.low() as u64) {
            return Err(QueryMemoryBindingError::QueryIdentityMismatch);
        }
        if !manager
            .pool()
            .is_some_and(|pool| std::ptr::eq(pool, scope.query().pool()))
        {
            return Err(QueryMemoryBindingError::Authority(CapacityError::Invalid {
                detail: "query scope belongs to a different memory pool",
            }));
        }
        Ok(Self {
            execution,
            owner: QueryMemoryOwner::Worker(scope),
            observation: manager.create_service_observation(),
        })
    }

    pub fn for_task(mut self, stage: u32) -> Result<Self, CoverageError> {
        match &mut self.owner {
            QueryMemoryOwner::Worker(scope) => {
                *scope = scope.open_peer(MemoryConsumer::Stage(stage))?
            }
            #[cfg(test)]
            QueryMemoryOwner::Fixture { .. } => {}
        }
        Ok(self)
    }

    pub fn memory_scope(&self) -> Option<&MemoryScope> {
        match &self.owner {
            QueryMemoryOwner::Worker(scope) => Some(scope),
            #[cfg(test)]
            QueryMemoryOwner::Fixture { .. } => None,
        }
    }

    pub fn check_live_limit(&self) -> crate::runtime::task::ExecutionResult<()> {
        self.live_limit_pending().map(|_| ())
    }

    pub(crate) fn live_limit_pending(&self) -> crate::runtime::task::ExecutionResult<bool> {
        use novarocks_memory::MemoryLimitStatus;
        let Some(scope) = self.memory_scope() else {
            return Ok(false);
        };
        match scope.limit_status() {
            MemoryLimitStatus::Open => Ok(false),
            MemoryLimitStatus::Publishing => Ok(true),
            MemoryLimitStatus::Exceeded(cause) => Err(
                crate::runtime::task::ExecutionFailure::task_memory_limit(scope, cause),
            ),
        }
    }

    pub const fn execution(&self) -> QueryExecutionId {
        self.execution
    }
    #[cfg(test)]
    pub fn authority(&self) -> &Arc<MemoryAuthority> {
        let QueryMemoryOwner::Fixture { authority, .. } = &self.owner else {
            panic!("only a fixture query memory binding owns a legacy authority");
        };
        authority
    }
    #[cfg(test)]
    pub fn account(&self) -> &Account {
        let QueryMemoryOwner::Fixture { account, .. } = &self.owner else {
            panic!("only a fixture query memory binding owns an account");
        };
        account
    }
    /// This authority comes from the already-bound original Work. It is
    /// never recovered from an attempt ID or current thread.
    pub fn delivery_account(&self) -> Option<&Account> {
        match &self.owner {
            #[cfg(test)]
            QueryMemoryOwner::Fixture { account, .. } => {
                account.work_limit_bytes().map(|_| account)
            }
            QueryMemoryOwner::Worker(_) => None,
        }
    }

    /// Binds the original Task memory to a synchronous execution step.
    pub fn run_attributed<T>(&self, run: impl FnOnce() -> T) -> ExecutionResult<T> {
        if let Some(scope) = self.memory_scope() {
            return scope
                .run(run)
                .map_err(|cause| ExecutionFailure::pooled_memory_refusal(scope, cause.into()));
        }
        match self.delivery_account() {
            Some(work) => work
                .run_work_scope(|| self.observation.run(run))
                .map_err(|cause| ExecutionFailure::from_domain(WorkPublicationFailure(cause))),
            None => Ok(self.observation.run(run)),
        }
    }

    /// Deliver the original area's non-escaping boundary view to the driver.
    pub(crate) fn run_attributed_with_boundaries<T>(
        &self,
        run: impl FnOnce(Option<&mut novarocks_memory::ActiveWorkScope<'_>>) -> T,
    ) -> ExecutionResult<T> {
        if let Some(scope) = self.memory_scope() {
            return scope
                .run(|| run(None))
                .map_err(|cause| ExecutionFailure::pooled_memory_refusal(scope, cause.into()));
        }
        match self.delivery_account() {
            Some(work) => work
                .run_work_scope_with_boundaries(|scope| self.observation.run(|| run(Some(scope))))
                .map(|(result, _)| result)
                .map_err(|cause| ExecutionFailure::from_domain(WorkPublicationFailure(cause))),
            None => Ok(self.observation.run(|| run(None))),
        }
    }

    /// Checks the original memory limit at a publication boundary.
    pub fn check_publication(&self) -> ExecutionResult<()> {
        if let Some(work) = self.delivery_account() {
            work.check_work_publication().map_err(|cause| {
                ExecutionFailure::from_domain(WorkPublicationFailure(cause.into()))
            })?;
        }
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
        match &self.owner {
            QueryMemoryOwner::Worker(scope)
                if runtime.node_memory().owns_pool(scope.query().pool()) =>
            {
                Ok(())
            }
            QueryMemoryOwner::Worker(_) => {
                Err(QueryMemoryBindingError::Authority(CapacityError::Invalid {
                    detail: "query scope belongs to a different runtime memory pool",
                }))
            }
            #[cfg(test)]
            QueryMemoryOwner::Fixture { .. } => {
                self.validate_fixture_authority(runtime.fixture_authority())
            }
        }
    }

    #[cfg(test)]
    fn validate_fixture_authority(
        &self,
        runtime_authority: Option<&Arc<MemoryAuthority>>,
    ) -> Result<(), QueryMemoryBindingError> {
        if let QueryMemoryOwner::Fixture { authority, account } = &self.owner
            && runtime_authority.is_some_and(|runtime| Arc::ptr_eq(runtime, authority))
        {
            return authority
                .validate_account(account)
                .map_err(QueryMemoryBindingError::Authority);
        }
        Err(QueryMemoryBindingError::Authority(CapacityError::Invalid {
            detail: "account belongs to another authority",
        }))
    }

    #[cfg(test)]
    fn validate_task(
        &self,
        identity: TaskIdentity,
        runtime_authority: &Arc<MemoryAuthority>,
    ) -> Result<(), QueryMemoryBindingError> {
        if identity.query_execution_id() != self.execution {
            return Err(QueryMemoryBindingError::TaskAttemptMismatch);
        }
        self.validate_fixture_authority(Some(runtime_authority))
    }
}
#[cfg(test)]
pub(crate) fn test_query_memory_binding(
    execution: QueryExecutionId,
    authority: Arc<MemoryAuthority>,
) -> QueryMemoryBinding {
    let account = authority
        .create_account(
            novarocks_memory::AccountKind::Work,
            novarocks_memory::ExternalRef::NONE,
        )
        .expect("test query memory account");
    QueryMemoryBinding::try_new(execution, authority, account).expect("test query memory binding")
}

#[cfg(test)]
pub(crate) fn test_task_memory_scope(limit: u64) -> MemoryScope {
    let manager = LocalMemoryManager::for_worker(128 * 1024 * 1024, 0, limit).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    query
        .open_memory_scope(
            &Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap()
}

#[cfg(test)]
#[path = "query_memory_tests.rs"]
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
